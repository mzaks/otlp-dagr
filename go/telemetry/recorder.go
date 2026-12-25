// Package telemetry records spans in a process and exports them as Dagr OTLP, without the
// OpenTelemetry SDK and without pdata (Dagr spec/53 §4.4).
//
// A span is a fixed struct in a reused batch; a full batch goes to an exporter goroutine,
// which encodes it once. The Dagr exporter (dagr.go) appends it to a spool. The protobuf
// ones (proto.go) exist for comparison: the same spans, the same recorder, another format.
//
// Telemetry never blocks the caller: when every batch buffer is waiting for the exporter,
// the batch is dropped and counted.
package telemetry

import (
	"sync"
	"sync/atomic"
	"time"
)

// MaxAttrs is how many attributes a span holds; more are counted as dropped.
const MaxAttrs = 8

// Attr is a string or an integer attribute. Key and Str should be constants or strings
// that outlive the batch: they are kept, not copied.
type Attr struct {
	Key   string
	Str   string
	Int   int64
	IsInt bool
}

// Span is one finished span.
type Span struct {
	TraceID    [16]byte
	SpanID     [8]byte
	Parent     [8]byte  // zero: a root span
	LinkTrace  [16]byte // zero: no link
	LinkSpan   [8]byte
	Name       string
	Start, End uint64 // unix nanoseconds
	Kind       uint8  // OTLP SpanKind: 1 internal, 5 consumer, ...
	Error      bool
	N, Dropped uint8
	Attrs      [MaxAttrs]Attr
}

// Str adds a string attribute.
func (s *Span) Str(key, v string) {
	if s.N == MaxAttrs {
		s.Dropped++
		return
	}
	s.Attrs[s.N] = Attr{Key: key, Str: v}
	s.N++
}

// Int adds an integer attribute.
func (s *Span) Int(key string, v int64) {
	if s.N == MaxAttrs {
		s.Dropped++
		return
	}
	s.Attrs[s.N] = Attr{Key: key, Int: v, IsInt: true}
	s.N++
}

// Resource is what every batch says about its producer.
type Resource struct {
	Service, Instance, Scope string
}

// Exporter writes one batch. Export is called from one goroutine; it must not keep spans.
type Exporter interface {
	Export(spans []Span) error
	Close() error
}

// Options tune a Pipeline; zero values take the defaults.
type Options struct {
	Batch  int           // spans per batch (512)
	Queue  int           // batches that may wait for the exporter (128)
	MaxAge time.Duration // a batch is handed over when its first span is this old (1 s)
}

// Stats counts what became of the recorded spans: Recorded == Exported + Dropped + Failed
// once the pipeline is closed.
type Stats struct {
	Recorded, Exported, Dropped, Failed, Batches int64
}

// Pipeline is one exporter and the recorders that feed it.
type Pipeline struct {
	o     Options
	exp   Exporter
	full  chan []Span
	free  chan []Span
	made  atomic.Int64 // batch buffers allocated so far
	done  chan struct{}
	close sync.Once
	err   atomic.Pointer[error]

	recorded, exported, dropped, failed, batches atomic.Int64
}

// NewPipeline starts the exporter goroutine.
func NewPipeline(exp Exporter, o Options) *Pipeline {
	if o.Batch <= 0 {
		o.Batch = 512
	}
	if o.Queue <= 0 {
		o.Queue = 128
	}
	if o.MaxAge <= 0 {
		o.MaxAge = time.Second
	}
	p := &Pipeline{o: o, exp: exp, full: make(chan []Span, o.Queue), free: make(chan []Span, o.Queue), done: make(chan struct{})}
	go func() {
		defer close(p.done)
		for b := range p.full {
			if err := p.exp.Export(b); err != nil {
				p.failed.Add(int64(len(b)))
				p.err.Store(&err)
			} else {
				p.exported.Add(int64(len(b)))
				p.batches.Add(1)
			}
			p.free <- b[:0]
		}
	}()
	return p
}

// Stats is what happened so far.
func (p *Pipeline) Stats() Stats {
	return Stats{p.recorded.Load(), p.exported.Load(), p.dropped.Load(), p.failed.Load(), p.batches.Load()}
}

// Err is the last export error, or nil.
func (p *Pipeline) Err() error {
	if e := p.err.Load(); e != nil {
		return *e
	}
	return nil
}

// Close exports what is queued and closes the exporter. Every recorder must be flushed and
// idle first.
func (p *Pipeline) Close() (err error) {
	p.close.Do(func() {
		close(p.full)
		<-p.done
		err = p.exp.Close()
	})
	return err
}

// buffer is an empty batch: a returned one, a new one while fewer than Queue exist, or nil.
func (p *Pipeline) buffer() []Span {
	select {
	case b := <-p.free:
		return b
	default:
	}
	for n := p.made.Load(); n < int64(p.o.Queue); n = p.made.Load() {
		if p.made.CompareAndSwap(n, n+1) {
			return make([]Span, 0, p.o.Batch)
		}
	}
	return nil
}

// Recorder collects the spans of ONE goroutine: it takes no lock.
type Recorder struct {
	p    *Pipeline
	cur  []Span
	lost Span // where a span goes while there is no buffer
}

// Recorder makes a recorder for one goroutine.
func (p *Pipeline) Recorder() *Recorder { return &Recorder{p: p} }

// Span is the next span to fill in, zeroed; it belongs to the caller until the next call
// on this recorder.
func (r *Recorder) Span() *Span {
	if len(r.cur) > 0 && (len(r.cur) == cap(r.cur) || r.old()) {
		r.Flush()
	}
	r.p.recorded.Add(1)
	if r.cur == nil {
		if r.cur = r.p.buffer(); r.cur == nil {
			r.p.dropped.Add(1)
			r.lost = Span{}
			return &r.lost
		}
	}
	r.cur = r.cur[:len(r.cur)+1]
	s := &r.cur[len(r.cur)-1]
	*s = Span{}
	return s
}

// old compares two spans' own clocks, so it costs no clock read.
func (r *Recorder) old() bool {
	last := r.cur[len(r.cur)-1].End
	first := r.cur[0].End
	return last > first && last-first > uint64(r.p.o.MaxAge)
}

// Flush hands the current batch to the exporter.
func (r *Recorder) Flush() {
	if len(r.cur) == 0 {
		return
	}
	// never blocks: at most Queue buffers exist, and the channel holds that many
	r.p.full <- r.cur
	r.cur = nil
}
