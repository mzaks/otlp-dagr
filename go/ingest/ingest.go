// Package ingest is the network side of a Dagr OTLP backend (Dagr spec/53 §3.2): a request's
// body is a signal graph (OtlpTraces, OtlpMetrics, OtlpLogs), and it becomes a spool record
// without being decoded. The array inside a record is byte for byte the one in the graph, so
// the graph is validated once and the array copied behind the record's own two fields.
package ingest

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"otlpdagr/spool"
	"otlpdagr/store"
	"otlpgen/dagr"
	gl "otlpgen/otlplogs"
	gm "otlpgen/otlpmetrics"
	gt "otlpgen/otlptraces"
)

// ContentType is what a request must declare.
const ContentType = "application/x-otlp-dagr"

// The request paths, one per signal, as in OTLP/HTTP.
const (
	TracesPath  = "/v1/traces"
	MetricsPath = "/v1/metrics"
	LogsPath    = "/v1/logs"
)

// MaxBody is the largest request taken.
const MaxBody = 16 << 20

var ErrMalformed = errors.New("ingest: malformed graph")

// Record validates body, a graph of the signal, and appends the spool record that holds its
// batch to dst. items is the record's count (spans, data points, log records); with none,
// dst comes back as it was. It is safe on any bytes: what it accepts, the spool's readers
// read without a panic.
func Record(dst []byte, sig spool.Signal, body []byte, received uint64) (out []byte, items uint32, err error) {
	defer func() { // the count walks accessors the graph's Open has accepted; belt and braces
		if r := recover(); r != nil {
			out, items, err = dst, 0, fmt.Errorf("%w: %v", ErrMalformed, r)
		}
	}()
	arr, err := batchArray(body)
	if err != nil || arr == nil {
		return dst, 0, err
	}
	// Validate the array where it will stand: as the last bytes of its buffer, so that no
	// element can reach past the array into what followed it in the request.
	graph := body
	if head := graphHead(len(arr)); len(body) != len(head)+len(arr) || string(body[:len(head)]) != string(head) {
		graph = append(head, arr...) // another writer's framing, or fields we do not know
	}
	// clipped: Go checks a slice expression against the capacity, and a request body read by
	// io.ReadAll has some to spare
	if items, err = open(sig, graph[:len(graph):len(graph)]); err != nil || items == 0 {
		return dst, 0, err
	}
	var env [32]byte
	e := append(env[:0], 1) // field 0, fixed: received
	e = binary.LittleEndian.AppendUint64(e, received)
	if dagr.LebLength(uint64(items)) < 4 { // field 1: the count, in the smaller form
		e = append(e, 2)
		e = binary.AppendUvarint(e, uint64(items))
	} else {
		e = append(e, 3)
		e = binary.LittleEndian.AppendUint32(e, items)
	}
	e = append(e, 5) // field 2, sized: the array
	dst = binary.AppendUvarint(dst, uint64(len(e)+len(arr)))
	return append(append(dst, e...), arr...), items, nil
}

// graphHead is what the generated builder writes before a root's only array of n bytes.
func graphHead(n int) []byte {
	return append(binary.AppendUvarint([]byte{0}, uint64(1+n)), 1)
}

// batchArray is the root's field 0, its size prefix included; nil when it is absent.
func batchArray(body []byte) ([]byte, error) {
	root, err := dagr.RootOffset(body)
	if err != nil {
		return nil, err
	}
	if root < 0 || root >= len(body) {
		return nil, ErrMalformed
	}
	node, ok := sized(body[root:])
	if !ok {
		return nil, ErrMalformed
	}
	_, hb := binary.Uvarint(node)
	fields := node[hb:]
	if len(fields) == 0 {
		return nil, nil
	}
	tag, tb := binary.Uvarint(fields)
	if tb <= 0 {
		return nil, ErrMalformed
	}
	if tag>>1 != 0 {
		return nil, nil
	}
	arr, ok := sized(fields[tb:])
	if !ok {
		return nil, ErrMalformed
	}
	return arr, nil
}

// sized is the size-prefixed block b starts with, prefix included.
func sized(b []byte) ([]byte, bool) {
	n, w := binary.Uvarint(b)
	if w <= 0 || n > uint64(len(b)-w) {
		return nil, false
	}
	return b[:w+int(n)], true
}

// open validates a graph and counts its items.
func open(sig spool.Signal, graph []byte) (n uint32, err error) {
	switch sig {
	case spool.Traces:
		root, err := gt.OpenOtlpTraces(graph)
		if err != nil {
			return 0, err
		}
		for rs := range root.ResourceSpansAll() {
			for ss := range rs.ScopeSpansAll() {
				k, _ := ss.SpansLen()
				n += uint32(k)
			}
		}
	case spool.Logs:
		root, err := gl.OpenOtlpLogs(graph)
		if err != nil {
			return 0, err
		}
		for rs := range root.ResourceLogsAll() {
			for ss := range rs.ScopeLogsAll() {
				k, _ := ss.LogRecordsLen()
				n += uint32(k)
			}
		}
	case spool.Metrics:
		root, err := gm.OpenOtlpMetrics(graph)
		if err != nil {
			return 0, err
		}
		for rs := range root.ResourceMetricsAll() {
			for ss := range rs.ScopeMetricsAll() {
				for m := range ss.MetricsAll() {
					n += points(m)
				}
			}
		}
	default:
		return 0, fmt.Errorf("ingest: no %v requests", sig)
	}
	return n, nil
}

// points counts a metric's data points.
func points(m gm.MetricAccessor) uint32 {
	d, ok := m.Data()
	if !ok {
		return 0
	}
	k := 0
	switch d.Tag() {
	case gm.MetricDataTagGauge:
		k, _ = d.Gauge().DataPointsLen()
	case gm.MetricDataTagSum:
		k, _ = d.Sum().DataPointsLen()
	case gm.MetricDataTagHistogram:
		k, _ = d.Histogram().DataPointsLen()
	case gm.MetricDataTagExponentialHistogram:
		k, _ = d.ExponentialHistogram().DataPointsLen()
	case gm.MetricDataTagSummary:
		k = d.SummaryLen()
	}
	return uint32(k)
}

// Handler answers POSTs of one signal by appending to ring. The request is acknowledged once
// the record is written (not synced); 503 means it was not, and the sender may try again.
type Handler struct {
	Signal spool.Signal
	Ring   *store.Ring

	mu  sync.Mutex // the ring's one writer
	buf []byte

	Requests, Items, Refused, Failed atomic.Int64
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	refuse := func(code int, msg string) {
		h.Refused.Add(1)
		http.Error(w, msg, code)
	}
	if r.Method != http.MethodPost {
		refuse(http.StatusMethodNotAllowed, "POST only")
		return
	}
	if r.Header.Get("Content-Type") != ContentType {
		refuse(http.StatusUnsupportedMediaType, "want "+ContentType)
		return
	}
	var body []byte
	var err error
	if n := r.ContentLength; n > 0 && n <= MaxBody {
		// read as it arrives, not n bytes up front: a sender can claim any length
		body, err = io.ReadAll(io.LimitReader(r.Body, n))
	} else {
		body, err = io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBody))
	}
	if err != nil {
		var big *http.MaxBytesError
		if errors.As(err, &big) {
			refuse(http.StatusRequestEntityTooLarge, "too large")
		} else {
			refuse(http.StatusBadRequest, "body cut short")
		}
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	rec, n, err := Record(h.buf[:0], h.Signal, body, uint64(time.Now().UnixNano()))
	if err != nil {
		refuse(http.StatusBadRequest, err.Error())
		return
	}
	h.buf = rec
	if n > 0 {
		if err := h.Ring.Append(rec); err != nil {
			h.Failed.Add(1)
			http.Error(w, "not stored", http.StatusServiceUnavailable)
			return
		}
	}
	h.Requests.Add(1)
	h.Items.Add(int64(n))
}
