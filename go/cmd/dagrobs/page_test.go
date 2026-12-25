//go:build unix

package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"otlpdagr/spool"
	"otlpdagr/store"
	"otlpgen/spanlog"
)

func spanBatch(at uint64) spanlog.Batch {
	return spanlog.Batch{ReceivedUnixNano: at, SpanCount: 0, ResourceSpans: []spanlog.ResourceSpans{}}
}

// A client that follows a ring sees every batch once and in order, while the ring grows and
// replaces its file; when its file is gone it is told so, by another generation.
func TestFollowASpool(t *testing.T) {
	dir := t.TempDir()
	r, _, err := store.OpenRingWith(filepath.Join(dir, "a.traces.dagr"), spool.NewHeader(spool.Traces, "test"),
		store.RingOptions{MaxBytes: 4000, KeepBytes: 2000})
	if err != nil {
		t.Fatal(err)
	}
	const total = 20000
	done := make(chan error, 1)
	go func() {
		for i := uint64(1); i <= total; i++ {
			if err := r.AppendWith(func(w *spool.Writer) error { return w.AppendTraces(spanBatch(i)) }); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	s := &server{dir: dir}
	var gen, from string
	var last uint64
	gens, went, finished := 0, 0, false
	for last < total {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			finished = true
		default:
		}
		w := httptest.NewRecorder()
		s.chunk(w, httptest.NewRequest("GET", "/spool?file=a.traces.dagr&last=100000&gen="+gen+"&from="+from, nil))
		if w.Code != http.StatusOK {
			t.Fatal(w.Code, w.Body)
		}
		goesOn := w.Header().Get("X-Spool-Gen") == gen
		if goesOn && w.Header().Get("X-Spool-From") != from {
			t.Fatalf("asked from %s, got %s of the same file", from, w.Header().Get("X-Spool-From"))
		}
		rd, err := spool.OpenBytes(w.Body.Bytes(), spool.Traces)
		if err != nil {
			t.Fatal(err)
		}
		var prev uint64
		if goesOn {
			prev = last
			went++
		} else {
			gens++
		}
		if err := rd.Forward(func(b spool.Batch) bool {
			if prev != 0 && b.ReceivedUnixNano != prev+1 {
				t.Fatalf("batch %d after %d", b.ReceivedUnixNano, prev)
			}
			prev = b.ReceivedUnixNano
			return true
		}); err != nil {
			t.Fatal(err)
		}
		if prev < last {
			t.Fatalf("back from %d to %d", last, prev)
		}
		if finished && prev != total {
			t.Fatalf("the writer is done and the client ends at %d", prev)
		}
		last, gen, from = prev, w.Header().Get("X-Spool-Gen"), w.Header().Get("X-Spool-End")
	}
	if gens < 2 {
		t.Fatalf("the ring was never replaced (%d answers went on)", went)
	}
	t.Logf("%d files seen, %d answers went on from the last", gens, went)
}

// Any cut of the tail reads backwards to whole batches, the newest first.
func TestTailCutAnywhere(t *testing.T) {
	dir := t.TempDir()
	w, err := spool.Create(filepath.Join(dir, "a.traces.dagr"), spool.Traces)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 20; i++ {
		if err := w.AppendTraces(spanBatch(i)); err != nil {
			t.Fatal(err)
		}
	}
	s := &server{dir: dir}
	most := 0
	for last := 0; last < 600; last++ {
		rec := httptest.NewRecorder()
		s.chunk(rec, httptest.NewRequest("GET", fmt.Sprintf("/spool?file=a.traces.dagr&last=%d", last), nil))
		rd, err := spool.OpenBytes(rec.Body.Bytes(), spool.Traces)
		if err != nil {
			t.Fatal(last, err)
		}
		n := 0
		rd.Reverse(func(b spool.Batch) bool { // ends in an error at the cut, if there is one
			if b.ReceivedUnixNano != uint64(20-n) {
				t.Fatalf("last=%d: batch %d at %d", last, b.ReceivedUnixNano, n)
			}
			n++
			return true
		})
		if n < most {
			t.Fatalf("last=%d: %d batches, fewer than a smaller cut", last, n)
		}
		most = n
	}
	if most != 20 {
		t.Fatalf("the whole tail has %d batches", most)
	}
	for _, name := range []string{"", "../a.traces.dagr", "..%2fa.traces.dagr", "a.log", "none.dagr"} {
		rec := httptest.NewRecorder()
		s.chunk(rec, httptest.NewRequest("GET", "/spool?file="+name, nil))
		if rec.Code != 400 && rec.Code != 404 {
			t.Fatalf("file=%s: %d", name, rec.Code)
		}
	}
}

func TestPageIsServed(t *testing.T) {
	for path, want := range map[string]string{"/": "<title>dagrobs</title>", "/app.js": "X-Spool-Gen", "/style.css": "--s1"} {
		rec := httptest.NewRecorder()
		page().ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code != 200 || !strings.Contains(rec.Body.String(), want) {
			t.Fatalf("%s: %d", path, rec.Code)
		}
		if !strings.Contains(rec.Header().Get("Content-Security-Policy"), "default-src 'none'") {
			t.Fatal("no policy")
		}
	}
}
