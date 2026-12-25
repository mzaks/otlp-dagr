package telemetry

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"otlpdagr/ingest"
	"otlpdagr/logbridge"
	"otlpdagr/pdatabridge"
	"otlpdagr/spool"
	"otlpdagr/store"
	gc "otlpgen/otlpcommon"
	gl "otlpgen/otlplogs"
)

func someLogs() []Log {
	return []Log{
		{Time: 1_766_600_000_000_000_001, Severity: Warn, Event: "slow", Body: "took 300 ms", TraceID: [16]byte{1, 2}, SpanID: [8]byte{3},
			Attrs: []Attr{{Key: "cursor", Int: 77, IsInt: true}, {Key: "stage", Str: "convert"}}},
		{Time: 2, Severity: Info, Event: "start"},
		{Time: 3, Severity: Error, Body: "é"},
	}
}

func records(t *testing.T, path string, sig spool.Signal) (out [][]byte) {
	t.Helper()
	r, err := spool.Open(path, sig)
	if err != nil {
		t.Fatal(err)
	}
	r.Forward(func(b spool.Batch) bool { out = append(out, b.Record); return true })
	return out
}

// A batch arrives the same over the network as through a shared file.
func TestNetworkAndFileStoreTheSame(t *testing.T) {
	dir := t.TempDir()
	mux := http.NewServeMux()
	for path, sig := range map[string]spool.Signal{ingest.TracesPath: spool.Traces, ingest.LogsPath: spool.Logs} {
		r, _, err := store.OpenRingWith(filepath.Join(dir, "net."+sig.String()), spool.NewHeader(sig, "b"), store.RingOptions{})
		if err != nil {
			t.Fatal(err)
		}
		mux.Handle(path, &ingest.Handler{Signal: sig, Ring: r})
	}
	srv := httptest.NewServer(mux)
	defer srv.Close()

	tn, ln := NewHTTPExporter(srv.URL+"/", res), NewHTTPLogs(srv.URL, res)
	tf, err := NewSpoolExporter(filepath.Join(dir, "file.t"), res, 0)
	lf, err2 := NewSpoolLogs(filepath.Join(dir, "file.l"), res, 0)
	if err != nil || err2 != nil {
		t.Fatal(err, err2)
	}
	for _, n := range []int{1, 512, 40} {
		if err := errors.Join(tn.Export(batch(n)), tf.Export(batch(n)), ln.ExportLogs(someLogs()), lf.ExportLogs(someLogs())); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []interface{ Close() error }{tn, tf, ln, lf} {
		c.Close()
	}
	a, b := records(t, filepath.Join(dir, "net."+spool.Traces.String()), spool.Traces), records(t, filepath.Join(dir, "file.t"), spool.Traces)
	la, lb := records(t, filepath.Join(dir, "net."+spool.Logs.String()), spool.Logs), records(t, filepath.Join(dir, "file.l"), spool.Logs)
	if len(a) != 3 || len(b) != 3 || len(la) != 3 || len(lb) != 3 {
		t.Fatal(len(a), len(b), len(la), len(lb))
	}
	pl := func(l plog.Logs) []byte { x, _ := (&plog.ProtoMarshaler{}).MarshalLogs(l); return x }
	pt := func(l ptrace.Traces) []byte { x, _ := (&ptrace.ProtoMarshaler{}).MarshalTraces(l); return x }
	for k := range a {
		if len(a[k]) != len(b[k]) || !bytes.Equal(pt(pdatabridge.FromRecord(a[k])), pt(pdatabridge.FromRecord(b[k]))) {
			t.Fatalf("traces batch %d differs", k)
		}
		if len(la[k]) != len(lb[k]) || !bytes.Equal(pl(logbridge.FromRecord(la[k])), pl(logbridge.FromRecord(lb[k]))) {
			t.Fatalf("logs batch %d differs", k)
		}
	}
	// and the logs are what was emitted, newest first
	r, _ := spool.Open(filepath.Join(dir, "file.l"), spool.Logs)
	want, k := someLogs(), 0
	err = store.Logs(r, true, func(rs gc.ResourceAccessor, ok bool, l gl.LogRecordAccessor) bool {
		w := want[2-k]
		at, _ := l.TimeUnixNano()
		ev, _ := l.EventName()
		sev, _ := l.SeverityNumber()
		id, _ := l.TraceID()
		n, _ := l.AttributesLen()
		if store.ServiceName(rs, ok) != "svc" || at != w.Time || ev != w.Event || uint8(sev) != w.Severity || n != len(w.Attrs) || (len(id) > 0) != (w.TraceID != [16]byte{}) {
			t.Errorf("log %d: %v %q %v %x %d", k, at, ev, sev, id, n)
		}
		k++
		return k < 3
	})
	if err != nil || k != 3 {
		t.Fatal(err, k)
	}
	if err := NewHTTPExporter("http://127.0.0.1:1", res).Export(batch(1)); err == nil {
		t.Fatal("no backend, no error")
	}
}

type slowLogs struct {
	gate chan struct{}
	n    int
}

func (f *slowLogs) ExportLogs(l []Log) error { <-f.gate; f.n += len(l); return nil }
func (f *slowLogs) Close() error             { return nil }

func TestLoggerNeverWaits(t *testing.T) {
	f := &slowLogs{gate: make(chan struct{})}
	l := NewLogger(f, time.Millisecond)
	l.Emit(Log{})
	time.Sleep(20 * time.Millisecond) // the exporter has it, and hangs
	for k := 0; k < 3*logCap; k++ {
		l.Emit(Log{Severity: Info})
	}
	if s := l.Stats(); s.Dropped != 2*logCap {
		t.Fatalf("%+v", s)
	}
	close(f.gate)
	l.Close()
	if s := l.Stats(); s.Recorded != 3*logCap+1 || s.Recorded != s.Exported+s.Dropped || f.n != int(s.Exported) {
		t.Fatalf("%+v, %d arrived", s, f.n)
	}
}
