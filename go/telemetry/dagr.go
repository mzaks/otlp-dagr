package telemetry

import (
	"time"

	cb "otlpdagr/commonbridge"
	"otlpdagr/spool"
	"otlpdagr/store"
	"otlpgen/dagr"
	cd "otlpgen/otlpcommondirect"
	d "otlpgen/otlptracesdirect"
)

// Encoder writes a batch of spans as Dagr: one pass, no value tree. Each span's value struct
// is built, written by the generated PutSpan and forgotten. The three container levels around
// the span array mirror the generated field order (as pdatabridge.StreamBuilder does);
// TestDagrMatchesGenerated gates the bytes.
type Encoder struct {
	res  Resource
	b    *dagr.Builder
	kv   [MaxAttrs]cd.KeyValue
	rkv  [2]cd.KeyValue
	link [1]d.Link
}

func NewEncoder(res Resource) *Encoder { return &Encoder{res: res, b: dagr.NewBuilder(0)} }

// AppendGraph encodes spans as an OtlpTraces buffer: the body of a network request.
func (w *Encoder) AppendGraph(dst []byte, spans []Span) []byte {
	b := w.b
	b.Reset()
	buf, i := b.Take()
	before := len(buf) - i
	buf, i = w.resourceSpans(spans, buf, i)
	buf, i = dagr.PutLEBAt(buf, i, 1) // field 0, sized
	buf, i = dagr.PutLEBAt(buf, i, uint64((len(buf)-i)-before))
	b.Put(buf, i)
	b.StoreLEB(0) // the root ends exactly at the framing word
	return b.AppendTo(dst)
}

// AppendRecord encodes spans as the content of a SpanLog Batch record.
func (w *Encoder) AppendRecord(dst []byte, received uint64, spans []Span) []byte {
	b := w.b
	b.Reset()
	buf, i := b.Take()
	before := len(buf) - i
	buf, i = w.resourceSpans(spans, buf, i)
	buf, i = dagr.PutLEBAt(buf, i, 5) // field 2, sized
	if c := uint64(len(spans)); dagr.LebLength(c) < 4 {
		buf, i = dagr.PutLEBTaggedAt(buf, i, c, 2)
	} else {
		buf, i = dagr.PutFixedAt(buf, i, c, 4)
		buf, i = dagr.PutLEBAt(buf, i, 3)
	}
	buf, i = dagr.PutFixedAt(buf, i, received, 8)
	buf, i = dagr.PutLEBAt(buf, i, 1)
	buf, i = dagr.PutLEBAt(buf, i, uint64((len(buf)-i)-before))
	b.Put(buf, i)
	return b.AppendTo(dst)
}

// resourceSpans writes the one-element ResourceSpans array: size, count, element.
func (w *Encoder) resourceSpans(spans []Span, buf []byte, i int) ([]byte, int) {
	b := w.b
	arr := len(buf) - i
	{ // ResourceSpans
		rs := len(buf) - i
		sss := len(buf) - i
		{ // ScopeSpans
			ss := len(buf) - i
			sps := len(buf) - i
			for k := len(spans) - 1; k >= 0; k-- {
				buf, i = d.PutSpan(w.span(&spans[k]), b, buf, i)
			}
			buf, i = dagr.PutLEBAt(buf, i, uint64(len(spans)))
			buf, i = dagr.PutLEBAt(buf, i, uint64((len(buf)-i)-sps))
			buf, i = dagr.PutLEBAt(buf, i, 3)
			buf, i = cd.PutInstrumentationScope(w.scope(), b, buf, i)
			buf, i = dagr.PutLEBAt(buf, i, 1)
			buf, i = dagr.PutLEBAt(buf, i, uint64((len(buf)-i)-ss))
		}
		buf, i = dagr.PutLEBAt(buf, i, 1)
		buf, i = dagr.PutLEBAt(buf, i, uint64((len(buf)-i)-sss))
		buf, i = dagr.PutLEBAt(buf, i, 3)
		buf, i = cd.PutResource(w.resource(), b, buf, i)
		buf, i = dagr.PutLEBAt(buf, i, 1)
		buf, i = dagr.PutLEBAt(buf, i, uint64((len(buf)-i)-rs))
	}
	buf, i = dagr.PutLEBAt(buf, i, 1)
	return dagr.PutLEBAt(buf, i, uint64((len(buf)-i)-arr))
}

func (w *Encoder) scope() cd.InstrumentationScope {
	return cd.InstrumentationScope{Name: cb.NonEmpty(w.res.Scope)}
}

func (w *Encoder) resource() cd.Resource {
	w.rkv[0] = cd.KeyValue{Key: cb.Some("service.name"), Value: cb.Some(cd.AnyValueStringValue(w.res.Service))}
	w.rkv[1] = cd.KeyValue{Key: cb.Some("service.instance.id"), Value: cb.Some(cd.AnyValueStringValue(w.res.Instance))}
	return cd.Resource{Attributes: cb.Some(w.rkv[:])}
}

// span is s as a value struct. It borrows s and w's scratch until the next call.
func (w *Encoder) span(s *Span) d.Span {
	out := d.Span{
		TraceID:           cb.Some(s.TraceID[:]),
		SpanID:            cb.Some(s.SpanID[:]),
		Name:              cb.NonEmpty(s.Name),
		Kind:              cb.Some(d.SpanKind(s.Kind)),
		StartTimeUnixNano: cb.NonZero(s.Start),
		EndTimeUnixNano:   cb.NonZero(s.End),
	}
	if s.Parent != ([8]byte{}) {
		out.ParentSpanID = cb.Some(s.Parent[:])
	}
	if s.N > 0 {
		for k := range s.Attrs[:s.N] {
			a := &s.Attrs[k]
			if a.IsInt {
				w.kv[k] = cd.KeyValue{Key: cb.Some(a.Key), Value: cb.Some(cd.AnyValueIntValue(a.Int))}
			} else {
				w.kv[k] = cd.KeyValue{Key: cb.Some(a.Key), Value: cb.Some(cd.AnyValueStringValue(a.Str))}
			}
		}
		out.Attributes = cb.Some(w.kv[:s.N])
	}
	if s.Dropped > 0 {
		out.DroppedAttributesCount = cb.Some(uint32(s.Dropped))
	}
	if s.LinkTrace != ([16]byte{}) {
		w.link[0] = d.Link{TraceID: cb.Some(s.LinkTrace[:]), SpanID: cb.Some(s.LinkSpan[:])}
		out.Links = cb.Some(w.link[:])
	}
	if s.Error {
		out.Status = cb.Some(d.Status{Code: cb.Some(d.StatusCode(2))})
	}
	return out
}

// SpoolExporter appends each batch to a SpanLog spool as one record. A failed write is
// recovered by the ring underneath: the spool is reopened, its torn tail cut off, before the
// next batch goes in.
type SpoolExporter struct {
	r   *store.Ring
	enc *Encoder
	buf []byte
}

// NewSpoolExporter creates the spool at path, or goes on with an existing one after
// recovering its tail. Past maxBytes the oldest batches are dropped (0: never).
func NewSpoolExporter(path string, res Resource, maxBytes int64) (*SpoolExporter, error) {
	r, _, err := store.OpenRingWith(path, spool.NewHeader(spool.Traces, res.Instance), ringOptions(maxBytes))
	if err != nil {
		return nil, err
	}
	return &SpoolExporter{r: r, enc: NewEncoder(res)}, nil
}

func ringOptions(maxBytes int64) store.RingOptions {
	return store.RingOptions{MaxBytes: maxBytes, KeepBytes: maxBytes / 2, Retry: time.Second}
}

func (e *SpoolExporter) Export(spans []Span) error {
	e.buf = e.enc.AppendRecord(e.buf[:0], uint64(time.Now().UnixNano()), spans)
	return e.r.Append(e.buf)
}

func (e *SpoolExporter) Close() error { return e.r.Close() }
