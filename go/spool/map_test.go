//go:build unix

package spool

import (
	"os"
	"path/filepath"
	"testing"

	"otlpgen/spanlog"
)

func mapCount(t *testing.T, path string) int {
	m, err := Map(path, Traces)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	n := 0
	if err := m.Reverse(func(Batch) bool { n++; return true }); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestMapWhileGrowingAndTorn(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.dagr")
	w, err := Create(path, Traces)
	if err != nil {
		t.Fatal(err)
	}
	add := func() {
		if err := w.AppendTraces(spanlog.Batch{ReceivedUnixNano: 1, SpanCount: 0, ResourceSpans: []spanlog.ResourceSpans{}}); err != nil {
			t.Fatal(err)
		}
	}
	if n := mapCount(t, path); n != 0 {
		t.Fatalf("an empty spool has %d records", n)
	}
	for i := 0; i < 50; i++ {
		add()
	}
	if n := mapCount(t, path); n != 50 {
		t.Fatalf("%d records, want 50", n)
	}
	done := make(chan struct{})
	go func() { // every Map of a growing spool is a whole prefix
		defer close(done)
		for i := 0; i < 5000; i++ {
			add()
		}
	}()
	for last := 50; ; {
		n := mapCount(t, path)
		if n < last {
			t.Fatalf("%d records after %d", n, last)
		}
		last = n
		select {
		case <-done:
			if n = mapCount(t, path); n != 5050 {
				t.Fatalf("%d records, want 5050", n)
			}
			st, _ := os.Stat(path)
			w.Close()
			os.Truncate(path, st.Size()-1) // a writer killed mid-write
			if n = mapCount(t, path); n != 5049 {
				t.Fatalf("torn: %d records, want 5049", n)
			}
			return
		default:
		}
	}
}
