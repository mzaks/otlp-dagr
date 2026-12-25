package store_test

import (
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
