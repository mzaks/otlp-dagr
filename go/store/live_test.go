package store_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"otlpdagr/internal/fixture"
	"otlpdagr/pdatabridge"
	"otlpdagr/spool"
	"otlpdagr/store"
	g "otlpgen/otlptraces"
	"otlpgen/spanlog"
)

func counts(t *testing.T, path string) (got []uint32) {
	t.Helper()
	r, err := spool.Open(path, spool.Traces)
	if err != nil {
		t.Fatal(err)
	}
	r.Forward(func(b spool.Batch) bool { got = append(got, b.Count); return true })
	if n, err := spool.CountBackward(r.Bytes(), spool.Traces); err != nil || n != len(got) {
		t.Fatalf("%d records forward, %d backward: %v", len(got), n, err)
	}
	return got
}

// A disk that fills up cuts a record short; the spool must be whole again once writes work.
func TestRingRecoversFromAPartialWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.dagr")
	r, _, err := store.OpenRing(path, store.RingOptions{})
	if err != nil {
		t.Fatal(err)
	}
	enc := pdatabridge.NewStreamBuilder()
	rec := func(n int) []byte { return enc.AppendRecord(nil, 1, fixture.TracesN(n)) }
	r.Append(rec(40))
	err = r.AppendWith(func(*spool.Writer) error {
		f, _ := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
		defer f.Close()
		b := rec(5)
		f.Write(b[:len(b)/2])
		return errors.New("no space left")
	})
	if err == nil || r.Err() == nil {
		t.Fatal("the failure was not reported")
	}
	if err := r.Append(rec(7)); err != nil {
		t.Fatal(err)
	}
	r.Close()
	if got := counts(t, path); fmt.Sprint(got) != "[40 7]" {
		t.Fatalf("batches %v", got)
	}
}

// With KeepBytes well below MaxBytes, a full ring compacts once in many appends, not on each.
func TestRingKeepsRoomForTheNextAppends(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.dagr")
	rec := pdatabridge.NewStreamBuilder().AppendRecord(nil, 1, fixture.TracesN(10))
	max := int64(100 * len(rec))
	r, _, err := store.OpenRing(path, store.RingOptions{MaxBytes: max, KeepBytes: max / 2})
	if err != nil {
		t.Fatal(err)
	}
	for k := 0; k < 1000; k++ {
		if err := r.Append(rec); err != nil {
			t.Fatal(err)
		}
		if st, _ := os.Stat(path); st.Size() > max {
			t.Fatalf("append %d left %d bytes, the budget is %d", k, st.Size(), max)
		}
	}
	r.Close()
	if n := r.Compactions(); n < 15 || n > 22 {
		t.Fatalf("%d compactions for 1000 appends", n)
	}
	if n := len(counts(t, path)); n < 45 {
		t.Fatalf("%d batches left", n)
	}
}

// A compaction that cannot write its copy loses nothing and does not stop the ring.
func TestRingSurvivesAFailedCompaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.dagr")
	rec := pdatabridge.NewStreamBuilder().AppendRecord(nil, 1, fixture.TracesN(10))
	r, _, _ := store.OpenRing(path, store.RingOptions{MaxBytes: int64(3 * len(rec))})
	if err := os.Mkdir(path+".compact", 0o755); err != nil { // the copy cannot be created
		t.Fatal(err)
	}
	for k := 0; k < 10; k++ {
		if err := r.Append(rec); err != nil {
			t.Fatal(err)
		}
	}
	if r.Err() == nil {
		t.Fatal("the failure was not reported")
	}
	if n := len(counts(t, path)); n != 10 {
		t.Fatalf("%d batches, want all 10", n)
	}
	os.Remove(path + ".compact")
	r.Append(rec)
	r.Close()
	if n := len(counts(t, path)); n > 3 {
		t.Fatalf("%d batches after the compaction works again", n)
	}
}

func proto(td ptrace.Traces) []byte {
	b, _ := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	return b
}

// Filter keeps what removing the other spans from the pdata keeps.
func TestFilterIsRemoveIf(t *testing.T) {
	f := store.NewFilter()
	for _, td := range []ptrace.Traces{fixture.TracesWide(), fixture.TracesN(300), fixture.TracesWithLinks(9)} {
		rec := pdatabridge.NewStreamBuilder().AppendRecord(nil, 1, td)
		for _, mod := range []byte{1, 2, 3, 255} {
			keep := func(id []byte) bool { return id[7]%mod == 0 }
			out, n := f.AppendRecord(nil, rec, 99, func(s g.SpanAccessor) bool { id, _ := s.SpanID(); return len(id) == 8 && keep(id) })
			want := ptrace.NewTraces()
			td.CopyTo(want)
			want.ResourceSpans().RemoveIf(func(rs ptrace.ResourceSpans) bool {
				rs.ScopeSpans().RemoveIf(func(ss ptrace.ScopeSpans) bool {
					ss.Spans().RemoveIf(func(s ptrace.Span) bool { id := s.SpanID(); return id.IsEmpty() || !keep(id[:]) })
					return ss.Spans().Len() == 0
				})
				return rs.ScopeSpans().Len() == 0
			})
			if n != want.SpanCount() {
				t.Fatalf("kept %d spans, want %d", n, want.SpanCount())
			}
			if n == 0 {
				if len(out) != 0 {
					t.Fatal("a record of nothing")
				}
				continue
			}
			a := spanlog.NewBatchAccessor(out, 0)
			if a.ReceivedUnixNano() != 99 || int(a.SpanCount()) != n || !bytes.Equal(proto(pdatabridge.FromRecord(out)), proto(want)) {
				t.Fatalf("mod %d: the filtered record differs", mod)
			}
			// written from values, it is the same record
			if !bytes.Equal(out, pdatabridge.NewStreamBuilder().AppendRecord(nil, 99, want)) {
				t.Fatalf("mod %d: not the writer's bytes", mod)
			}
		}
	}
}

// A trace whose halves are in two spools is decided once, on its whole duration.
func TestDecideAcrossSpools(t *testing.T) {
	spoolOf := func(start, end uint64) *store.Query {
		td := ptrace.NewTraces()
		s := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		s.SetTraceID([16]byte{1, 2})
		s.SetSpanID([8]byte{byte(start)})
		s.SetStartTimestamp(pcommon.Timestamp(start))
		s.SetEndTimestamp(pcommon.Timestamp(end))
		path := filepath.Join(t.TempDir(), "s.dagr")
		w, _ := spool.Create(path, spool.Traces)
		w.AppendRecord(pdatabridge.NewStreamBuilder().AppendRecord(nil, end, td))
		w.Close()
		q, err := store.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		return q
	}
	a, b := spoolOf(100, 110), spoolOf(180, 200)
	s := store.Sampler{Policy: store.SampleSlowerThan(50)}
	d, err := s.DecideAll(1000, a, b)
	if err != nil || len(d.Sampled) != 1 || d.Sampled[0].DurationNanos() != 100 || d.Sampled[0].Spans != 2 || d.Sampled[0].Batches != 2 {
		t.Fatalf("%v %+v", err, d)
	}
	for _, q := range []*store.Query{a, b} {
		if d, _ := s.Decide(q, 1000); len(d.Sampled) != 0 {
			t.Fatal("half a trace looks slow")
		}
	}
	// a window that begins after the first spool's batch
	s.Window.Since = 150
	if d, _ := s.DecideAll(1000, a, b); d.Stats.SpansExamined != 1 {
		t.Fatalf("Since: %d spans", d.Stats.SpansExamined)
	}
}
