package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/golang/snappy"
	"github.com/google/uuid"
	me "github.com/hashicorp/go-multierror"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/prompb"
	log "github.com/sirupsen/logrus"
)

const metricsNamespace = "prometheus_rw_proxy"

var (
	metricTimeseriesBatchesReceived = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Name:      "timeseries_batches_received_total",
		Help:      "The total number of batches received.",
	})
	metricTimeseriesBatchesReceivedBytes = promauto.NewHistogram(prometheus.HistogramOpts{
		Namespace: metricsNamespace,
		Name:      "timeseries_batches_received_bytes",
		Help:      "Size in bytes of timeseries batches received.",
		Buckets:   []float64{0.5, 1, 10, 25, 100, 250, 500, 1000, 5000, 10000, 30000, 300000, 600000, 1800000, 3600000},
	})
	metricTimeseriesSkipped = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Name:      "timeseries_skipped_total",
		Help:      "The total number of timeseries skipped.",
	}, []string{"reason"})
	metricTimeseriesReceived = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Name:      "timeseries_received_total",
		Help:      "The total number of timeseries received.",
	}, []string{"tenant"})
	metricTimeseriesRequestDurationMilliseconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: metricsNamespace,
		Name:      "timeseries_request_duration_milliseconds",
		Help:      "HTTP write request duration for tenant-specific timeseries in milliseconds, filtered by response code.",
		Buckets:   []float64{0.5, 1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000, 1800000, 3600000},
	},
		[]string{"code", "tenant"},
	)
	metricTimeseriesRequestErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Name:      "timeseries_request_errors_total",
		Help:      "The total number of tenant-specific timeseries writes that yielded errors.",
	}, []string{"tenant"})
	metricTimeseriesRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Name:      "timeseries_requests_total",
		Help:      "The total number of tenant-specific timeseries writes.",
	}, []string{"tenant"})
	metricInflightRequests = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Name:      "inflight_requests",
		Help:      "The number of write requests currently being processed.",
	})
	metricRequestsRejected = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Name:      "requests_rejected_total",
		Help:      "The total number of write requests rejected because max_inflight_requests was reached.",
	})
)

type result struct {
	code     int
	body     []byte
	duration float64
	tenant   string
	err      error
}

type processor struct {
	cfg config

	srv *http.Server
	cli *http.Client

	shuttingDown uint32

	// inflight is a semaphore bounding concurrent write requests (nil = unlimited).
	inflight chan struct{}

	auth struct {
		egressHeader string
	}
}

func newProcessor(c config) *processor {
	p := &processor{
		cfg: c,
	}

	transport := &http.Transport{
		MaxIdleConns:        c.MaxConnsPerHost,
		MaxIdleConnsPerHost: c.MaxConnsPerHost,
		IdleConnTimeout:     c.MaxConnDuration,
		TLSHandshakeTimeout: 10 * time.Second,
		DisableCompression:  true,
		ForceAttemptHTTP2:   true,
		Protocols:           httpProtocols(),
	}

	// For testing - if testClient is provided, use it
	if c.testClient != nil {
		p.cli = c.testClient
	} else {
		p.cli = &http.Client{
			Transport: transport,
			Timeout:   c.Timeout,
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /-/ready", p.handleReady)
	mux.HandleFunc("POST "+c.ListenPath, p.handleWrite)

	p.srv = &http.Server{
		Addr:         c.Listen,
		Handler:      mux,
		ReadTimeout:  c.Timeout,
		WriteTimeout: c.Timeout,
		IdleTimeout:  c.IdleTimeout,
		TLSConfig: &tls.Config{
			NextProtos: []string{"h2", "http/1.1"},
			MinVersion: tls.VersionTLS12,
		},
	}

	// Configure HTTP/2 for server only if enabled
	if c.EnableHTTP2 {
		p.srv.Protocols = httpProtocols()
		p.srv.HTTP2 = &http.HTTP2Config{
			MaxConcurrentStreams: c.Concurrency,
		}
	}

	if c.MaxInflightRequests > 0 {
		p.inflight = make(chan struct{}, c.MaxInflightRequests)
	}

	if c.Auth.Egress.Username != "" {
		authString := fmt.Sprintf("%s:%s", c.Auth.Egress.Username, c.Auth.Egress.Password)
		p.auth.egressHeader = "Basic " + base64.StdEncoding.EncodeToString([]byte(authString))
	}

	return p
}

func (p *processor) run() error {
	var listener net.Listener
	var err error

	// For testing
	if p.cfg.testListener != nil {
		listener = p.cfg.testListener
	} else {
		if listener, err = net.Listen("tcp", p.cfg.Listen); err != nil {
			return err
		}
	}

	go func() {
		var err error
		if p.cfg.TLSCertFile != "" && p.cfg.TLSKeyFile != "" {
			err = p.srv.ServeTLS(listener, p.cfg.TLSCertFile, p.cfg.TLSKeyFile)
		} else {
			err = p.srv.Serve(listener)
		}
		if err != nil && err != http.ErrServerClosed {
			log.Errorf("Server error: %v", err)
		}
	}()

	return nil
}

func (p *processor) handleReady(w http.ResponseWriter, _ *http.Request) {
	if atomic.LoadUint32(&p.shuttingDown) == 1 {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (p *processor) getClientIP(r *http.Request) string {
	// Check X-Forwarded-For first
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		// Take first IP from comma-separated list
		if idx := strings.Index(xff, ","); idx != -1 {
			return strings.TrimSpace(xff[:idx])
		}
		return xff
	}

	// Check X-Real-IP
	if xri := r.Header.Get("X-Real-IP"); xri != "" {
		return xri
	}

	// Fall back to RemoteAddr
	host, _, _ := net.SplitHostPort(r.RemoteAddr)
	return host
}

func (p *processor) handleWrite(w http.ResponseWriter, r *http.Request) {
	// Reject before reading the body when too many requests are in flight:
	// queueing them would only grow memory while upstream is slow.
	if !p.acquireInflight() {
		metricRequestsRejected.Inc()
		log.Debugf("proc: src=%s: max_inflight_requests (%d) reached, rejecting", p.getClientIP(r), p.cfg.MaxInflightRequests)
		// Prometheus retries 5xx and honours Retry-After (429 is only retried with retry_on_http_429).
		w.Header().Set("Retry-After", "1")
		http.Error(w, "too many in-flight requests", http.StatusServiceUnavailable)
		return
	}
	defer p.releaseInflight()

	// Check request size limit if configured
	if p.cfg.MaxRequestBodySize > 0 && r.ContentLength > int64(p.cfg.MaxRequestBodySize) {
		http.Error(w, "Request too large", http.StatusRequestEntityTooLarge)
		return
	}

	var body []byte
	var err error

	if p.cfg.MaxRequestBodySize > 0 {
		body, err = io.ReadAll(io.LimitReader(r.Body, int64(p.cfg.MaxRequestBodySize)))
	} else {
		body, err = io.ReadAll(r.Body)
	}

	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	metricTimeseriesBatchesReceivedBytes.Observe(float64(len(body)))
	metricTimeseriesBatchesReceived.Inc()

	wrReqIn, err := p.unmarshal(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	tenantPrefix := p.cfg.Tenant.Prefix

	if p.cfg.Tenant.PrefixPreferSource {
		sourceTenantPrefix := r.Header.Get(p.cfg.Tenant.Header)
		if sourceTenantPrefix != "" {
			tenantPrefix = sourceTenantPrefix + "-"
		}
	}

	clientIP := p.getClientIP(r)
	reqID, _ := uuid.NewRandom()

	if len(wrReqIn.Timeseries) == 0 {
		// If there's metadata - just accept the request and drop it
		if len(wrReqIn.Metadata) > 0 {
			if p.cfg.Metadata && p.cfg.Tenant.Default != "" {
				// For metadata, use the default target (no routing)
				result := p.send(clientIP, reqID, tenantPrefix+p.cfg.Tenant.Default, p.cfg.Target, wrReqIn)
				if result.err != nil {
					http.Error(w, result.err.Error(), http.StatusInternalServerError)
					log.Errorf("proc: src=%s req_id=%s: unable to proxy metadata: %s", clientIP, reqID, result.err)
					return
				}
				w.WriteHeader(result.code)
				_, _ = w.Write(result.body)
			}
			return
		}

		http.Error(w, "No timeseries found in the request", http.StatusBadRequest)
		return
	}

	m, err := p.createWriteRequests(wrReqIn)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	metricTenant := ""
	var errs *me.Error
	results := p.dispatch(clientIP, reqID, tenantPrefix, m)

	code, body := http.StatusOK, []byte("Ok")

	// Return 204 regardless of errors if AcceptAll is enabled
	if p.cfg.Tenant.AcceptAll {
		code, body = http.StatusNoContent, nil
	} else {
		for _, result := range results {
			if p.cfg.MetricsIncludeTenant {
				metricTenant = result.tenant
			}

			metricTimeseriesRequests.WithLabelValues(metricTenant).Inc()

			if result.err != nil {
				metricTimeseriesRequestErrors.WithLabelValues(metricTenant).Inc()
				errs = me.Append(errs, result.err)
				log.Errorf("proc: src=%s %s", clientIP, result.err)
				continue
			}

			if result.code < 200 || result.code >= 300 {
				if p.cfg.LogResponseErrors {
					log.Errorf("proc: src=%s req_id=%s HTTP code %d (%s)", clientIP, reqID, result.code, string(result.body))
				}
			}

			if result.code > code {
				code, body = result.code, result.body
			}

			metricTimeseriesRequestDurationMilliseconds.WithLabelValues(strconv.Itoa(result.code), metricTenant).Observe(result.duration)
		}

		if errs.ErrorOrNil() != nil {
			http.Error(w, errs.Error(), http.StatusInternalServerError)
			return
		}
	}

	// Pass back max status code from upstream response
	w.WriteHeader(code)
	_, _ = w.Write(body)
}

// acquireInflight reserves a slot for a write request without waiting.
func (p *processor) acquireInflight() bool {
	if p.inflight != nil {
		select {
		case p.inflight <- struct{}{}:
		default:
			return false
		}
	}
	metricInflightRequests.Inc()
	return true
}

func (p *processor) releaseInflight() {
	metricInflightRequests.Dec()
	if p.inflight != nil {
		<-p.inflight
	}
}

type writeRequestWithRouting struct {
	writeRequest *prompb.WriteRequest
	routingValue string
}

func (p *processor) createWriteRequests(wrReqIn *prompb.WriteRequest) (map[string]*writeRequestWithRouting, error) {
	m := map[string]*writeRequestWithRouting{}
	skippedCount := 0

	for _, ts := range wrReqIn.Timeseries {
		tenant, routingValue, err := p.processTimeseries(&ts)
		if err != nil {
			// Log the error but continue processing other timeseries
			log.Debugf("proc: Skipping timeseries: %s", err)

			reason := "unknown"
			if strings.Contains(err.Error(), "not found") {
				reason = "tenant_label_not_found"
			} else if strings.Contains(err.Error(), "not allowed") {
				reason = "tenant_label_value_not_allowed"
			}

			metricTimeseriesSkipped.WithLabelValues(reason).Inc()
			skippedCount++
			continue
		}

		// if tenant value match tenant DispatchAll value append timeserie to all tenant in allowlist
		if tenant == p.cfg.Tenant.DispatchAll {
			for _, t := range p.cfg.Tenant.AllowList {
				metricTimeseriesReceived.WithLabelValues(t).Inc()
				wrReqOutWithRouting, ok := m[t]
				if !ok {
					wrReqOutWithRouting = &writeRequestWithRouting{
						writeRequest: &prompb.WriteRequest{},
						routingValue: routingValue,
					}
					m[t] = wrReqOutWithRouting
				}

				wrReqOutWithRouting.writeRequest.Timeseries = append(wrReqOutWithRouting.writeRequest.Timeseries, ts)
			}
			continue
		}

		// if tenant value match is a list, append timeserie
		tenants := strings.Split(tenant, ",")
		slices.Sort(tenants)
		tenants = slices.Compact(tenants)
		for _, t := range tenants {
			if p.cfg.MetricsIncludeTenant {
				metricTimeseriesReceived.WithLabelValues(t).Inc()
			} else {
				metricTimeseriesReceived.WithLabelValues("").Inc()
			}

			wrReqOutWithRouting, ok := m[t]
			if !ok {
				wrReqOutWithRouting = &writeRequestWithRouting{
					writeRequest: &prompb.WriteRequest{},
					routingValue: routingValue,
				}
				m[t] = wrReqOutWithRouting
			}

			wrReqOutWithRouting.writeRequest.Timeseries = append(wrReqOutWithRouting.writeRequest.Timeseries, ts)
		}
	}

	if skippedCount > 0 {
		log.Infof("proc: Skipped %d timeseries due to missing tenant labels", skippedCount)
	}

	// Return error only if ALL timeseries were invalid
	if len(m) == 0 && len(wrReqIn.Timeseries) > 0 {
		return nil, fmt.Errorf("no valid timeseries found - all missing/skipping tenant labels")
	}

	return m, nil
}

func (p *processor) unmarshal(b []byte) (*prompb.WriteRequest, error) {
	decoded, err := snappy.Decode(nil, b)
	if err != nil {
		return nil, errors.Wrap(err, "Unable to unpack snappy")
	}

	req := &prompb.WriteRequest{}
	if err = proto.Unmarshal(decoded, req); err != nil {
		return nil, errors.Wrap(err, "Unable to unmarshal protobuf")
	}

	return req, nil
}

// marshalBufPool holds scratch buffers for the protobuf and snappy encodings.
var marshalBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 64*1024)
		return &b
	},
}

func getMarshalBuf(size int) *[]byte {
	bp, ok := marshalBufPool.Get().(*[]byte)
	if !ok {
		b := make([]byte, 0, size)
		bp = &b
	}
	if cap(*bp) < size {
		*bp = make([]byte, size)
	}
	*bp = (*bp)[:size]
	return bp
}

// marshal returns the snappy-compressed protobuf of wr.
//
// snappy.Encode allocates a destination of MaxEncodedLen(len(src)) (~ the
// uncompressed size) and returns a sub-slice of it: keeping that result alive
// during the upstream round trip retains the whole uncompressed-sized buffer.
// Encode into pooled scratch buffers and return a right-sized copy instead.
func (p *processor) marshal(wr *prompb.WriteRequest) ([]byte, error) {
	size := wr.Size()
	raw := getMarshalBuf(size)
	defer marshalBufPool.Put(raw)

	// Marshal to Protobuf
	if _, err := wr.MarshalTo(*raw); err != nil {
		return nil, err
	}

	// Compress with Snappy
	enc := getMarshalBuf(snappy.MaxEncodedLen(size))
	defer marshalBufPool.Put(enc)
	compressed := snappy.Encode(*enc, *raw)

	out := make([]byte, len(compressed))
	copy(out, compressed)
	return out, nil
}

func (p *processor) dispatch(clientIP string, reqID uuid.UUID, tenantPrefix string, m map[string]*writeRequestWithRouting) []result {
	var wg sync.WaitGroup
	results := make([]result, len(m))

	i := 0
	for tenant, wrReqWithRouting := range m {
		wg.Add(1)

		go func(idx int, tenant string, wrReqWithRouting *writeRequestWithRouting) {
			defer wg.Done()

			// Determine target URL based on routing value
			targetURL := p.getTargetURL(wrReqWithRouting.routingValue)

			r := p.send(clientIP, reqID, tenant, targetURL, wrReqWithRouting.writeRequest)
			results[idx] = r
		}(i, tenantPrefix+tenant, wrReqWithRouting)

		i++
	}

	wg.Wait()
	return results
}

func removeOrdered(slice []prompb.Label, s int) []prompb.Label {
	return append(slice[:s], slice[s+1:]...)
}

func (p *processor) findTenantSimple(labels []prompb.Label, configuredLabels []string) (tenant string, idx int) {
	for i, label := range labels {
		for _, configuredLabel := range configuredLabels {
			if label.Name == configuredLabel {
				// Try regex matching first if available
				if len(LabelValueRegex) > 0 {
					for _, matcher := range LabelValueRegex {
						if matcher.Regex.MatchString(label.Value) {
							return matcher.Name, i
						}
					}
				}
				// Default to label value
				return label.Value, i
			}
		}
	}
	return "", -1
}

func (p *processor) findRoutingLabel(labels []prompb.Label, routingLabel string) (value string, idx int) {
	if routingLabel == "" {
		return "", -1
	}

	for i, label := range labels {
		if label.Name == routingLabel {
			return label.Value, i
		}
	}
	return "", -1
}

func (p *processor) getTargetURL(routingValue string) string {
	// If no routing configured, use default target
	if p.cfg.Routing.Label == "" || len(p.cfg.Routing.TargetMap) == 0 {
		return p.cfg.Target
	}

	// If routing value is empty, use default target
	if routingValue == "" {
		return p.cfg.Target
	}

	// Lookup in target map
	if targetURL, ok := p.cfg.Routing.TargetMap[routingValue]; ok {
		return targetURL
	}

	// Fallback to default target
	return p.cfg.Target
}

func (p *processor) processTimeseries(ts *prompb.TimeSeries) (tenant string, routingValue string, err error) {
	// Extract routing label first (before tenant, as we might remove it)
	routingValue, routingIdx := p.findRoutingLabel(ts.Labels, p.cfg.Routing.Label)

	tenant, tenantIdx := p.findTenantSimple(ts.Labels, p.cfg.Tenant.LabelList)

	var dispatchAll bool
	if tenant != "" && tenant == p.cfg.Tenant.DispatchAll {
		dispatchAll = true
	}

	// dispatch to more than one tenant
	if tenant != "" && strings.Contains(tenant, ",") {
		for _, t := range strings.Split(tenant, ",") {
			if len(p.cfg.Tenant.AllowList) > 0 && !slices.Contains(p.cfg.Tenant.AllowList, t) {
				return "", "", fmt.Errorf("label(s) %v value '%s' not allowed: %v", p.cfg.Tenant.LabelList, t, ts)
			}
			if t == "" {
				return "", "", fmt.Errorf("label(s) %v value '%s' not allowed (empty): %v", p.cfg.Tenant.LabelList, t, ts)
			}
		}
		dispatchAll = true
	}

	if !dispatchAll && tenant != "" && len(p.cfg.Tenant.AllowList) > 0 {
		if !slices.Contains(p.cfg.Tenant.AllowList, tenant) {
			return "", "", fmt.Errorf("label(s) %v value '%s' not allowed: %v", p.cfg.Tenant.LabelList, tenant, ts)
		}
	}

	if tenant == "" {
		if p.cfg.Tenant.Default == "" {
			return "", "", fmt.Errorf("label(s) %v not found in timeseries with labels: %v",
				p.cfg.Tenant.LabelList, ts)
		}

		tenant = p.cfg.Tenant.Default
	}

	// Remove labels if configured
	// Note: We need to handle both removals carefully due to index shifting
	labelsToRemove := []int{}

	if p.cfg.Routing.LabelRemove && routingIdx >= 0 {
		labelsToRemove = append(labelsToRemove, routingIdx)
	}

	if p.cfg.Tenant.LabelRemove && tenantIdx >= 0 {
		labelsToRemove = append(labelsToRemove, tenantIdx)
	}

	// Sort indices in descending order to avoid index shifting issues
	if len(labelsToRemove) > 0 {
		// Remove duplicates and sort descending
		uniqueIndices := make(map[int]bool)
		for _, idx := range labelsToRemove {
			uniqueIndices[idx] = true
		}

		sortedIndices := make([]int, 0, len(uniqueIndices))
		for idx := range uniqueIndices {
			sortedIndices = append(sortedIndices, idx)
		}

		// Sort descending
		for i := 0; i < len(sortedIndices); i++ {
			for j := i + 1; j < len(sortedIndices); j++ {
				if sortedIndices[i] < sortedIndices[j] {
					sortedIndices[i], sortedIndices[j] = sortedIndices[j], sortedIndices[i]
				}
			}
		}

		// Remove in descending order to maintain correct indices
		// Order is important. See:
		// https://github.com/thanos-io/thanos/issues/6452
		// https://github.com/prometheus/prometheus/issues/11505
		for _, idx := range sortedIndices {
			ts.Labels = removeOrdered(ts.Labels, idx)
		}
	}

	return tenant, routingValue, nil
}

func (p *processor) send(clientIP string, reqID uuid.UUID, tenant string, targetURL string, wr *prompb.WriteRequest) result {
	start := time.Now()
	r := result{tenant: tenant}

	buf, err := p.marshal(wr)
	if err != nil {
		r.err = err
		return r
	}

	req, err := http.NewRequest(http.MethodPost, targetURL, bytes.NewReader(buf))
	if err != nil {
		r.err = err
		return r
	}

	p.fillRequestHeaders(clientIP, reqID, tenant, req)

	if p.auth.egressHeader != "" {
		req.Header.Set("Authorization", p.auth.egressHeader)
	}

	resp, err := p.cli.Do(req)
	if err != nil {
		r.err = err
		return r
	}
	defer resp.Body.Close()

	r.code = resp.StatusCode
	r.body, err = io.ReadAll(resp.Body)
	if err != nil {
		r.err = err
		return r
	}

	r.duration = time.Since(start).Seconds() * 1000 // Convert to milliseconds

	return r
}

func (p *processor) fillRequestHeaders(clientIP string, reqID uuid.UUID, tenant string, req *http.Request) {
	req.Header.Set("User-Agent", "prometheus-rw-proxy/"+Version)
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	req.Header.Set("X-Prometheus-RW-Proxy-Client", clientIP)
	req.Header.Set("X-Prometheus-RW-Proxy-ReqID", reqID.String())
	req.Header.Set(p.cfg.Tenant.Header, tenant)
}

func (p *processor) close() error {
	// Signal that we're shutting down
	atomic.StoreUint32(&p.shuttingDown, 1)
	// Let healthcheck detect that we're offline
	time.Sleep(p.cfg.TimeoutShutdown)
	// Shutdown gracefully
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return p.srv.Shutdown(ctx)
}

// httpProtocols enables HTTP/1.1 and HTTP/2 (over TLS).
func httpProtocols() *http.Protocols {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetHTTP2(true)
	return protocols
}
