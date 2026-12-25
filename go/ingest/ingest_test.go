package ingest

import (
	"bytes"
	"errors"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pprofile"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"otlpdagr/internal/fixture"
	"otlpdagr/logbridge"
	"otlpdagr/metricbridge"
	"otlpdagr/pdatabridge"
	"otlpdagr/profilebridge"
	"otlpdagr/spool"
	"otlpdagr/store"
)

type testCase struct {
	name          string
	sig           spool.Signal
	graph, record []byte                       // the same batch, as a request and as a record
	fromGraph     func([]byte) ([]byte, error) // to protobuf, a canonical form
	fromRecord    func([]byte) []byte
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func cases() []testCase {
	pt := func(td ptrace.Traces) []byte { return must((&ptrace.ProtoMarshaler{}).MarshalTraces(td)) }
	pm := func(md pmetric.Metrics) []byte { return must((&pmetric.ProtoMarshaler{}).MarshalMetrics(md)) }
	pl := func(ld plog.Logs) []byte { return must((&plog.ProtoMarshaler{}).MarshalLogs(ld)) }
	traces := func(name string, td ptrace.Traces) testCase {
		return testCase{name, spool.Traces, pdatabridge.ToBytes(td), pdatabridge.NewStreamBuilder().AppendRecord(nil, 77, td),
			func(b []byte) ([]byte, error) {
				t, err := pdatabridge.ToTraces(b)
				if err != nil {
					return nil, err
				}
				return pt(t), nil
			}, func(b []byte) []byte { return pt(pdatabridge.FromRecord(b)) }}
	}
	metrics := func(name string, md pmetric.Metrics) testCase {
		return testCase{name, spool.Metrics, metricbridge.ToBytes(md), metricbridge.NewStreamBuilder().AppendRecord(nil, 77, md),
			func(b []byte) ([]byte, error) {
				m, err := metricbridge.ToMetrics(b)
				if err != nil {
					return nil, err
				}
				return pm(m), nil
			}, func(b []byte) []byte { return pm(metricbridge.FromRecord(b)) }}
	}
	logs := func(name string, ld plog.Logs) testCase {
		return testCase{name, spool.Logs, logbridge.ToBytes(ld), logbridge.NewStreamBuilder().AppendRecord(nil, 77, ld),
			func(b []byte) ([]byte, error) {
				l, err := logbridge.ToLogs(b)
				if err != nil {
					return nil, err
				}
				return pl(l), nil
			}, func(b []byte) []byte { return pl(logbridge.FromRecord(b)) }}
	}
	profiles := func(name string, pd pprofile.Profiles) testCase {
		pb := func(pd pprofile.Profiles) []byte { return must((&pprofile.ProtoMarshaler{}).MarshalProfiles(pd)) }
		return testCase{name, spool.Profiles, profilebridge.ToBytes(pd), profilebridge.NewStreamBuilder().AppendRecord(nil, 77, pd),
			func(b []byte) ([]byte, error) {
				p, err := profilebridge.ToProfiles(b)
				if err != nil {
					return nil, err
				}
				return pb(p), nil
			}, func(b []byte) []byte { return pb(profilebridge.FromRecord(b)) }}
	}
	return []testCase{
		profiles("profiles wide", fixture.ProfilesWide()), profiles("profiles", fixture.ProfilesBatch(300, 60, 40)),
		traces("traces wide", fixture.TracesWide()), traces("traces", fixture.TracesN(700)), traces("traces links", fixture.TracesWithLinks(5)),
		metrics("metrics wide", fixture.MetricsWide()), metrics("metrics", fixture.MetricsBatch(20, 9)),
		logs("logs wide", fixture.LogsWide()), logs("logs", fixture.LogsBatch(300)),
	}
}

// The record equals the one written from the same batch without a network in between.
func TestRecordIsTheWritersRecord(t *testing.T) {
	for _, c := range cases() {
		got, n, err := Record(nil, c.sig, c.graph, 77)
		if err != nil || n == 0 || !bytes.Equal(got, c.record) {
			t.Errorf("%s: %d items, %v; %d bytes, the writer's record has %d", c.name, n, err, len(got), len(c.record))
		}
	}
}

func TestOtherFramingsAndEmptyGraphs(t *testing.T) {
	c := cases()[2]
	// the same root behind three unrelated bytes: an offset in the framing word
	moved := append([]byte{3 << 2, 0xff, 0xff, 0xff}, c.graph[1:]...)
	if got, _, err := Record(nil, c.sig, moved, 77); err != nil || !bytes.Equal(got, c.record) {
		t.Errorf("a moved root: %v", err)
	}
	if got, _, err := Record(nil, c.sig, append(bytes.Clone(c.graph), "trailing"...), 77); err != nil || !bytes.Equal(got, c.record) {
		t.Errorf("trailing bytes: %v", err)
	}
	if got, n, err := Record([]byte("x"), c.sig, []byte{0, 0}, 77); err != nil || n != 0 || string(got) != "x" {
		t.Errorf("an empty graph: %q, %d, %v", got, n, err)
	}
}

// Whatever is accepted holds the batch the graph holds, and reads without a panic.
func TestHostileBytes(t *testing.T) {
	for _, c := range cases() {
		if strings.HasSuffix(c.name, "wide") || c.name == "traces links" {
			t.Run(c.name, func(t *testing.T) {
				t.Parallel()
				accepted, refused := 0, 0
				try := func(b []byte, what string, at int) {
					rec, n, err := Record(nil, c.sig, b, 77)
					if err != nil {
						refused++
						return
					}
					if n == 0 {
						return
					}
					accepted++
					want, err := c.fromGraph(b[:len(b):len(b)])
					if err != nil {
						t.Fatalf("%s %d: accepted what the graph's reader refuses: %v", what, at, err)
					}
					if !bytes.Equal(c.fromRecord(rec), want) {
						t.Fatalf("%s %d: the record holds another batch than the graph", what, at)
					}
				}
				for k := range c.graph {
					try(c.graph[:k:k], "cut at", k)
				}
				b := append(make([]byte, 0, len(c.graph)+300), c.graph...) // capacity to spare, as io.ReadAll leaves
				for k := range b {
					for _, v := range []byte{0, 1, 0x7f, 0x80, 0xff, b[k] + 1} {
						old := b[k]
						b[k] = v
						try(b, "byte", k)
						b[k] = old
					}
				}
				r := rand.New(rand.NewSource(1))
				for k := 0; k < 2000; k++ {
					b := make([]byte, r.Intn(64))
					r.Read(b)
					try(b, "random", k)
				}
				if accepted == 0 || refused == 0 {
					t.Fatalf("%d accepted, %d refused: the sweep tested nothing", accepted, refused)
				}
			})
		}
	}
}

func TestHandler(t *testing.T) {
	c := cases()[3]
	path := filepath.Join(t.TempDir(), "r.dagr")
	ring, _, err := store.OpenRingWith(path, spool.NewHeader(spool.Traces, "r"), store.RingOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h := &Handler{Signal: spool.Traces, Ring: ring}
	srv := httptest.NewServer(h)
	defer srv.Close()
	post := func(ct string, body []byte) int {
		resp, err := http.Post(srv.URL, ct, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	for _, k := range []struct {
		ct   string
		body []byte
		want int
	}{{ContentType, c.graph, 200}, {ContentType, []byte{0, 0}, 200}, {"application/x-protobuf", c.graph, 415},
		{ContentType, c.graph[:len(c.graph)/2], 400}, {ContentType, nil, 400}, {ContentType, make([]byte, MaxBody+1), 413}} {
		if got := post(k.ct, k.body); got != k.want {
			t.Errorf("%s, %d bytes: %d, want %d", k.ct, len(k.body), got, k.want)
		}
	}
	if resp, _ := http.Get(srv.URL); resp.StatusCode != 405 {
		t.Errorf("GET: %d", resp.StatusCode)
	}
	ring.AppendWith(func(*spool.Writer) error { return errors.New("disk full") })
	ring2 := h.Ring
	h.Ring, _, _ = store.OpenRingWith(filepath.Join(t.TempDir(), "x"), spool.NewHeader(spool.Traces, "r"), store.RingOptions{Retry: 1 << 40})
	h.Ring.AppendWith(func(*spool.Writer) error { return errors.New("disk full") })
	if got := post(ContentType, c.graph); got != 503 {
		t.Errorf("a full disk: %d", got)
	}
	h.Ring = ring2
	if got := post(ContentType, c.graph); got != 200 {
		t.Errorf("after recovery: %d", got)
	}
	r, err := spool.Open(path, spool.Traces)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := spool.CountBackward(r.Bytes(), spool.Traces); n != 2 || err != nil || h.Items.Load() != 1400 || h.Refused.Load() != 5 {
		t.Errorf("%d records, %v, %d items, %d refused", n, err, h.Items.Load(), h.Refused.Load())
	}
}

func BenchmarkRecord(b *testing.B) {
	c := cases()[3]
	var buf []byte
	b.ReportAllocs()
	b.SetBytes(int64(len(c.graph)))
	for b.Loop() {
		buf, _, _ = Record(buf[:0], c.sig, c.graph, 77)
	}
}
