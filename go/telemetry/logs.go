package telemetry

import (
	"sync"
	"time"

	cb "otlpdagr/commonbridge"
	"otlpdagr/spool"
	"otlpdagr/store"
	"otlpgen/logrecordlog"
	cd "otlpgen/otlpcommondirect"
	ld "otlpgen/otlplogsdirect"
)

// Severities, as OTLP numbers them.
const (
	Info  = 9
	Warn  = 13
	Error = 17
)

// Log is one log record. A zero TraceID means it belongs to no trace.
type Log struct {
	Time     uint64 // unix nanoseconds; Emit fills in now when it is 0
	Severity uint8
	Event    string // what kind of event it is: a constant
	Body     string
	TraceID  [16]byte
	SpanID   [8]byte
	Attrs    []Attr
}

// LogExporter writes one batch of logs; it must not keep it.
type LogExporter interface {
	ExportLogs(logs []Log) error
	Close() error
}

// Logger collects logs from any goroutine and exports them every MaxAge. Logs are rare
// where spans are not, so this is a lock and plain value structs. Emit never waits for the
// exporter: past Cap waiting logs, new ones are dropped and counted.
type Logger struct {
	exp     LogExporter
	mu      sync.Mutex
	waiting []Log
	st      Stats
	stop    chan struct{}
	done    chan struct{}
}

const logCap = 4096

// NewLogger starts the exporter goroutine.
func NewLogger(exp LogExporter, every time.Duration) *Logger {
	l := &Logger{exp: exp, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(l.done)
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				l.flush()
			case <-l.stop:
				l.flush()
				return
			}
		}
	}()
	return l
}

func (l *Logger) Emit(g Log) {
	if g.Time == 0 {
		g.Time = uint64(time.Now().UnixNano())
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.st.Recorded++
	if len(l.waiting) >= logCap {
		l.st.Dropped++
		return
	}
	l.waiting = append(l.waiting, g)
}

func (l *Logger) flush() {
	l.mu.Lock()
	b := l.waiting
	l.waiting = nil
	l.mu.Unlock()
	if len(b) == 0 {
		return
	}
	err := l.exp.ExportLogs(b)
	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		l.st.Failed += int64(len(b))
		return
	}
	l.st.Exported += int64(len(b))
	l.st.Batches++
}

// Stats is what happened so far.
func (l *Logger) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.st
}

// Close exports what is waiting. Nothing may be emitted after it.
func (l *Logger) Close() error {
	close(l.stop)
	<-l.done
	return l.exp.Close()
}

// LogValues is a batch as generated value structs.
func LogValues(res Resource, logs []Log) []ld.ResourceLogs {
	recs := make([]ld.LogRecord, len(logs))
	for k := range logs {
		g := &logs[k]
		r := ld.LogRecord{TimeUnixNano: cb.NonZero(g.Time), ObservedTimeUnixNano: cb.NonZero(g.Time),
			SeverityNumber: cb.NZ(ld.SeverityNumber(g.Severity)), EventName: cb.NonEmpty(g.Event)}
		if g.Body != "" {
			r.Body = cb.Some(cd.AnyValueStringValue(g.Body))
		}
		if g.TraceID != ([16]byte{}) {
			r.TraceID, r.SpanID = cb.Some(g.TraceID[:]), cb.Some(g.SpanID[:])
		}
		if len(g.Attrs) > 0 {
			kv := make([]cd.KeyValue, len(g.Attrs))
			for j, a := range g.Attrs {
				v := cd.AnyValueStringValue(a.Str)
				if a.IsInt {
					v = cd.AnyValueIntValue(a.Int)
				}
				kv[j] = cd.KeyValue{Key: cb.Some(a.Key), Value: cb.Some(v)}
			}
			r.Attributes = cb.Some(kv)
		}
		recs[k] = r
	}
	e := NewEncoder(res)
	return []ld.ResourceLogs{{Resource: cb.Some(e.resource()),
		ScopeLogs: cb.Some([]ld.ScopeLogs{{Scope: cb.Some(e.scope()), LogRecords: cb.Some(recs)}})}}
}

// SpoolLogs appends each batch to a LogRecordLog spool.
type SpoolLogs struct {
	r   *store.Ring
	res Resource
}

// NewSpoolLogs is NewSpoolExporter for logs.
func NewSpoolLogs(path string, res Resource, maxBytes int64) (*SpoolLogs, error) {
	r, _, err := store.OpenRingWith(path, spool.NewHeader(spool.Logs, res.Instance), ringOptions(maxBytes))
	if err != nil {
		return nil, err
	}
	return &SpoolLogs{r: r, res: res}, nil
}

func (e *SpoolLogs) ExportLogs(logs []Log) error {
	return e.r.AppendWith(func(w *spool.Writer) error {
		return w.AppendLogs(logrecordlog.Batch{ReceivedUnixNano: uint64(time.Now().UnixNano()), LogRecordCount: uint32(len(logs)),
			ResourceLogs: LogValues(e.res, logs)})
	})
}

func (e *SpoolLogs) Close() error { return e.r.Close() }
