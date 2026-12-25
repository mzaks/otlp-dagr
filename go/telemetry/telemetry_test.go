package telemetry

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"

	cb "otlpdagr/commonbridge"
	"otlpdagr/pdatabridge"
	"otlpdagr/spool"
	d "otlpgen/otlptracesdirect"
	"otlpgen/spanlog"
)

var res = Resource{Service: "svc", Instance: "svc-1", Scope: "test"}

// batch has every shape a Span can take.
func batch(n int) []Span {
	out := make([]Span, n)
	for k := range out {
		s := &out[k]
		s.TraceID[0], s.TraceID[15], s.SpanID[7] = 1, byte(k), byte(k+1)
		s.Name, s.Kind = [...]string{"message", "convert", "publish"}[k%3], uint8(1+k%5)
		s.Start = 1_766_600_000_000_000_000 + uint64(k)*1000
		s.End = s.Start + 12_345
		if k%3 > 0 {
			s.Parent[0] = 9
		}
		if k%4 == 1 {
			s.LinkTrace[3], s.LinkSpan[2] = 7, 8
		}
		s.Error = k%7 == 2
		for j := 0; j < k%(MaxAttrs+3); j++ {
			if j%2 == 0 {
				s.Int(fmt.Sprint("int", j), int64(j*1000-k))
			} else {
				s.Str(fmt.Sprint("str", j), fmt.Sprint("value ", k))
			}
		}
	}
	return out
}

func values(spans []Span) []d.ResourceSpans {
	enc := NewEncoder(res)
	var out []d.Span
	for k := range spans {
		v := NewEncoder(res).span(&spans[k]) // an encoder each: a value borrows its scratch
		out = append(out, v)
	}
	return []d.ResourceSpans{{Resource: cb.Some(enc.resource()),
		ScopeSpans: cb.Some([]d.ScopeSpans{{Scope: cb.Some(enc.scope()), Spans: cb.Some(out)}})}}
}

func TestDagrMatchesGenerated(t *testing.T) {
	for _, n := range []int{1, 2, 40, 700} {
		spans := batch(n)
		v := values(spans)
		enc := NewEncoder(res)
		if got, want := enc.AppendGraph(nil, spans), d.BuildOtlpTraces(d.TracesData{ResourceSpans: cb.Some(v)}); !bytes.Equal(got, want) {
			t.Fatalf("%d spans: the graph differs from the generated builder's (%d / %d bytes)", n, len(got), len(want))
		}
		h := spool.NewHeader(spool.Traces, "x")
		dir := t.TempDir()
		a, err := spool.CreateWith(filepath.Join(dir, "a"), h)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := spool.CreateWith(filepath.Join(dir, "b"), h)
		if err := a.AppendTraces(spanlog.Batch{ReceivedUnixNano: 77, SpanCount: uint32(n), ResourceSpans: v}); err != nil {
			t.Fatal(err)
		}
		if err := b.AppendRecord(enc.AppendRecord(nil, 77, spans)); err != nil {
			t.Fatal(err)
		}
		a.Close()
		b.Close()
		ra, _ := spool.Open(filepath.Join(dir, "a"), spool.Traces)
		rb, _ := spool.Open(filepath.Join(dir, "b"), spool.Traces)
		if !bytes.Equal(ra.Bytes(), rb.Bytes()) {
			t.Fatalf("%d spans: the record differs from the generated writer's", n)
		}
	}
}

// marshal is a canonical form of a batch, for comparing the two formats.
func marshal(t *testing.T, td ptrace.Traces) []byte {
	b, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestProtoIsTheSameBatch(t *testing.T) {
	for _, n := range []int{1, 40, 700} {
		spans := batch(n)
		td, err := (&ptrace.ProtoUnmarshaler{}).UnmarshalTraces(NewProtoEncoder(res).Encode(spans))
		if err != nil {
			t.Fatal(err)
		}
		dt, err := pdatabridge.ToTraces(NewEncoder(res).AppendGraph(nil, spans))
		if err != nil {
			t.Fatal(err)
		}
		if td.SpanCount() != n || !bytes.Equal(marshal(t, td), marshal(t, dt)) {
			t.Fatalf("%d spans: protobuf and Dagr carry different batches", n)
		}
	}
}

type fake struct {
	gate chan struct{}
	fail bool
	n    int
}

func (f *fake) Export(s []Span) error {
	if f.gate != nil {
		<-f.gate
	}
	if f.fail {
		return errors.New("disk full")
	}
	f.n += len(s)
	return nil
}
func (f *fake) Close() error { return nil }

func TestRecorderCountsEverySpan(t *testing.T) {
	for _, c := range []struct {
		name string
		f    *fake
	}{{"healthy", &fake{}}, {"stuck", &fake{gate: make(chan struct{})}}, {"failing", &fake{fail: true}}} {
		p := NewPipeline(c.f, Options{Batch: 8, Queue: 4})
		r := p.Recorder()
		for k := 0; k < 1000; k++ { // a stuck exporter must not block this loop
			r.Span().End = uint64(k)
		}
		r.Flush()
		if c.f.gate != nil {
			if p.Stats().Dropped == 0 {
				t.Fatal("a stuck exporter dropped nothing")
			}
			close(c.f.gate)
		}
		p.Close()
		s := p.Stats()
		if s.Recorded != 1000 || s.Exported+s.Dropped+s.Failed != 1000 || int(s.Exported) != c.f.n {
			t.Fatalf("%s: %+v", c.name, s)
		}
		if c.f.fail && (s.Failed == 0 || p.Err() == nil) {
			t.Fatalf("failures not reported: %+v", s)
		}
	}
}

// A disk that fills up cuts a record short; the spool must be whole again once writes work.
func TestSpoolRecoversFromAPartialWrite(t *testing.T) {
	defer func(d time.Duration) { retryAfter = d }(retryAfter)
	retryAfter = 0
	path := filepath.Join(t.TempDir(), "s.dagr")
	e, err := NewSpoolExporter(path, res)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Export(batch(40)); err != nil {
		t.Fatal(err)
	}
	f, _ := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	rec := NewEncoder(res).AppendRecord(nil, 1, batch(40))
	f.Write(rec[:len(rec)/2])
	f.Close()
	e.w.Close() // the next append fails, as on a full disk
	if e.Export(batch(5)) == nil {
		t.Fatal("the append should have failed")
	}
	if err := e.Export(batch(7)); err != nil {
		t.Fatal(err)
	}
	e.Close()
	r, err := spool.Open(path, spool.Traces)
	if err != nil {
		t.Fatal(err)
	}
	var got []uint32
	r.Forward(func(b spool.Batch) bool { got = append(got, b.Count); return true })
	if n, err := spool.CountBackward(r.Bytes(), spool.Traces); err != nil || n != 2 || fmt.Sprint(got) != "[40 7]" {
		t.Fatalf("batches %v, %d backwards, %v", got, n, err)
	}
}

func TestEncodingDoesNotAllocate(t *testing.T) {
	spans := batch(512)
	enc, pb := NewEncoder(res), NewProtoEncoder(res)
	buf := enc.AppendRecord(nil, 1, spans)
	pb.Encode(spans)
	if n := testing.AllocsPerRun(20, func() { buf = enc.AppendRecord(buf[:0], 1, spans); pb.Encode(spans) }); n > 0 {
		t.Fatalf("%v allocations per batch", n)
	}
}

func BenchmarkEncode(b *testing.B) {
	spans := batch(512)
	for k := range spans { // the shape the services record: four attributes
		spans[k].N, spans[k].Dropped = 4, 0
		for j := range spans[k].Attrs {
			spans[k].Attrs[j] = Attr{Key: "atproto.attr", Int: int64(k * 1000), IsInt: j%2 == 0, Str: "app.bsky.feed.like"}
		}
	}
	enc, pb := NewEncoder(res), NewProtoEncoder(res)
	var buf []byte
	b.Run("dagr", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			buf = enc.AppendRecord(buf[:0], 1, spans)
		}
		b.ReportMetric(float64(len(buf))/512, "B/span")
	})
	b.Run("proto", func(b *testing.B) {
		b.ReportAllocs()
		var m []byte
		for b.Loop() {
			m = pb.Encode(spans)
		}
		b.ReportMetric(float64(len(m))/512, "B/span")
	})
}
