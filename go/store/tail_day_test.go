package store_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"otlpdagr/spool"
	"otlpdagr/store"
)

// cpuNow is the process's CPU time.
func cpuNow() time.Duration {
	var ru syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// The trace picker over a recorded traces spool, a pass every 10 s of its own clock, as the
// backend runs it: DAY=received.traces.dagr go test -run TestTailDay -v ./store
func TestTailDay(t *testing.T) {
	path := os.Getenv("DAY")
	if path == "" {
		t.Skip("DAY: a recorded traces spool")
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	fi, _ := f.Stat()
	mem, err := syscall.Mmap(int(f.Fd()), 0, int(fi.Size()), syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Munmap(mem)
	r, err := spool.OpenBytes(mem, spool.Traces)
	if err != nil {
		t.Fatal(err)
	}
	type rec struct {
		at  uint64
		raw []byte
		n   uint32
	}
	var recs []rec
	if err := r.Reverse(func(b spool.Batch) bool {
		recs = append(recs, rec{b.ReceivedUnixNano, b.Record, b.Count})
		return true
	}); err != nil {
		t.Fatal(err)
	}
	slices.Reverse(recs)
	tail := &store.Tail{Wait: 5 * sec, Reach: 30 * sec,
		Policy: store.SampleAny(store.SampleErrors, store.SampleSlowerThan(1e8), store.SampleShare(1000))}
	var out bytes.Buffer
	k, passes, spans := 0, 0, 0
	var total store.TailStats
	var c time.Duration
	live := filepath.Join(t.TempDir(), "received.traces.dagr")
	w, err := spool.Create(live, spool.Traces)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for now := recs[0].at + 60*sec; k < len(recs) && passes < 200; now += 10 * sec {
		for ; k < len(recs) && recs[k].at <= now; k++ {
			spans += int(recs[k].n)
			if err := w.AppendRecord(recs[k].raw); err != nil {
				t.Fatal(err)
			}
		}
		c0 := cpuNow()
		m, err := spool.Map(live, spool.Traces)
		if err != nil {
			t.Fatal(err)
		}
		qu := store.NewQuery(m.Reader)
		qu.Validate = true
		st, err := tail.Pass(now, []*store.Query{qu}, func(b []byte) error { out.Write(b); return nil })
		if err != nil {
			t.Fatal(err)
		}
		m.Close()
		c += cpuNow() - c0
		passes++
		total.Decided, total.Kept, total.Spans, total.Late = total.Decided+st.Decided, total.Kept+st.Kept, total.Spans+st.Spans, total.Late+st.Late
	}
	fmt.Printf("%d passes over %d spans: %v CPU, %v a pass, %.0f ns a span; %d judged, %d kept with %d spans, %d late, %d bytes\n",
		passes, spans, c.Round(time.Millisecond), (c / time.Duration(passes)).Round(time.Microsecond), float64(c)/float64(spans),
		total.Decided, total.Kept, total.Spans, total.Late, out.Len())
	if p := os.Getenv("DAY_OUT"); p != "" {
		os.WriteFile(p, out.Bytes(), 0o644)
	}
}
