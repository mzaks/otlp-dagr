package store_test

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"otlpdagr/pdatabridge"
	"otlpdagr/spool"
	"otlpdagr/store"
)

const sec = uint64(1e9)

// Two services write one trace every 100 ms between them, in batches a second long. Whatever
// the passes' timing, a trace is kept once, with all its spans, and only when it should be.
func TestTailKeepsEachTraceOnce(t *testing.T) {
	for seed := int64(0); seed < 5; seed++ {
		rng := rand.New(rand.NewSource(seed))
		dir := t.TempDir()
		var ws [2]*spool.Writer
		var paths [2]string
		for k := range ws {
			paths[k] = filepath.Join(dir, fmt.Sprint(k))
			ws[k], _ = spool.Create(paths[k], spool.Traces)
		}
		enc := pdatabridge.NewStreamBuilder()
		kept := map[pcommon.TraceID]int{}
		tail := &store.Tail{Wait: 5 * sec, Reach: 30 * sec, Policy: store.SampleAny(store.SampleErrors, store.SampleSlowerThan(sec/2))}
		pass := func(now uint64) store.TailStats {
			var qs []*store.Query
			for _, p := range paths {
				q, err := store.Open(p)
				if err != nil {
					t.Fatal(err)
				}
				qs = append(qs, q)
			}
			fail := rng.Intn(4) == 0 // a full disk at the first record: nothing is lost, only later
			st, err := tail.Pass(now, qs, func(rec []byte) error {
				if fail {
					return errors.New("full")
				}
				td := pdatabridge.FromRecord(rec)
				for _, rs := range td.ResourceSpans().All() {
					for _, ss := range rs.ScopeSpans().All() {
						for _, s := range ss.Spans().All() {
							kept[s.TraceID()]++
						}
					}
				}
				return nil
			})
			if err != nil && !fail {
				t.Fatal(err)
			}
			return st
		}
		want, n := map[pcommon.TraceID]int{}, 0
		start := 1000 * sec
		next := start + 7*sec
		for s := uint64(0); s < 60; s++ {
			var td [2]ptrace.Traces
			var sp [2]ptrace.SpanSlice
			for k := range td {
				td[k] = ptrace.NewTraces()
				sp[k] = td[k].ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans()
			}
			for i := uint64(0); i < 10; i++ {
				n++
				id := pcommon.TraceID{1, byte(n >> 8), byte(n)}
				at := start + s*sec + i*sec/10
				gap := uint64(rng.Intn(100)) * 1e6 // to the second service
				bad := rng.Intn(20) == 0
				if rng.Intn(20) == 0 {
					gap = sec*3/5 + uint64(rng.Intn(100))*1e6 // slow only across the two
				}
				for k := range sp {
					x := sp[k].AppendEmpty()
					x.SetTraceID(id)
					x.SetSpanID([8]byte{byte(k + 1)})
					x.SetStartTimestamp(pcommon.Timestamp(at + uint64(k)*gap))
					x.SetEndTimestamp(pcommon.Timestamp(at + uint64(k)*gap + 1000))
					if bad && k == 1 {
						x.Status().SetCode(ptrace.StatusCodeError)
					}
				}
				if bad || gap > sec/2 {
					want[id] = 2
				}
			}
			now := start + (s+1)*sec + sec
			for k := range ws {
				if err := ws[k].AppendRecord(enc.AppendRecord(nil, now, td[k])); err != nil {
					t.Fatal(err)
				}
			}
			for next <= now {
				pass(next)
				next += uint64(1+rng.Intn(9)) * sec
			}
		}
		for k := uint64(0); k < 20; k++ { // enough that one succeeds
			pass(start + (90+k)*sec)
		}
		if len(want) < 20 || fmt.Sprint(kept) != fmt.Sprint(want) {
			t.Fatalf("seed %d: kept %d traces, want %d\n%v\n%v", seed, len(kept), len(want), kept, want)
		}
		// a span after the decision is counted, not copied
		for k := range ws {
			ws[k].Close()
		}
	}
}

// A spool that is compacted between passes, and holds a record no reader accepts: every other
// trace is still kept once and whole, and the bad record is reported once.
func TestTailOverARing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ring")
	ring, _, err := store.OpenRing(path, store.RingOptions{MaxBytes: 12 << 10, KeepBytes: 8 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer ring.Close()
	enc := pdatabridge.NewStreamBuilder()
	tail := &store.Tail{Wait: 5 * sec, Reach: 30 * sec, Policy: store.SampleShare(1)}
	kept, reported := map[pcommon.TraceID]int{}, 0
	pass := func(now uint64) {
		q, err := store.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		q.Validate = true
		if _, err := tail.Pass(now, []*store.Query{q}, func(rec []byte) error {
			for _, rs := range pdatabridge.FromRecord(rec).ResourceSpans().All() {
				for _, s := range rs.ScopeSpans().At(0).Spans().All() {
					kept[s.TraceID()]++
				}
			}
			return nil
		}); err != nil {
			reported++
		}
	}
	const n = 300
	now := 1000 * sec
	for i := 1; i <= n; i++ {
		now += sec
		td := ptrace.NewTraces()
		spans := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans()
		for k := max(1, i-1); k <= i; k++ { // a trace's two spans come in two records
			s := spans.AppendEmpty()
			s.SetTraceID(pcommon.TraceID{1, byte(k >> 8), byte(k)})
			s.SetStartTimestamp(pcommon.Timestamp(now - sec))
			s.SetEndTimestamp(pcommon.Timestamp(now))
		}
		rec := enc.AppendRecord(nil, now, td)
		if i == n/2 { // a trace ID that claims more bytes than there are
			bad := enc.AppendRecord(nil, now, td)
			at := bytes.Index(bad, []byte{1, byte((i - 1) >> 8), byte(i - 1), 0, 0})
			bad[at-1] = 0xff
			if err := ring.Append(bad); err != nil {
				t.Fatal(err)
			}
		}
		if err := ring.Append(rec); err != nil {
			t.Fatal(err)
		}
		if i%3 == 0 {
			pass(now)
		}
	}
	pass(now + 10*sec)
	if ring.Compactions() < 2 || reported != 1 {
		t.Fatalf("%d compactions, %d errors", ring.Compactions(), reported)
	}
	for i := 1; i <= n; i++ {
		want := 2
		if i == n {
			want = 1
		}
		if got := kept[pcommon.TraceID{1, byte(i >> 8), byte(i)}]; got != want {
			t.Fatalf("trace %d: %d spans kept, want %d", i, got, want)
		}
	}
}

func TestShareIsTheSameEverywhere(t *testing.T) {
	keep, n := store.SampleShare(100), 0
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 100000; i++ {
		var s store.Summary
		rng.Read(s.ID[:])
		if keep(s) != keep(store.Summary{ID: s.ID, Spans: 9}) {
			t.Fatal("not decided from the ID alone")
		}
		if keep(s) {
			n++
		}
	}
	if n < 850 || n > 1150 || store.SampleShare(0)(store.Summary{}) {
		t.Fatalf("%d of 100000", n)
	}
}
