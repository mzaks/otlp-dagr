//go:build unix

package regionlog

import (
	"bytes"
	"path/filepath"
	"testing"

	"go.opentelemetry.io/collector/pdata/pmetric"

	mr "otlpgen/metricsregion"

	"otlpdagr/metricbridge"
	"otlpdagr/shmdirect"
	"otlpdagr/shmpoll"
	dagrshmreceiver "otlpdagr/shmreceiver"
	"otlpdagr/spool"
)

// app publishes every instrument kind, with points of one metric apart from each other.
func app(tb testing.TB, dir string, extra int) *shmdirect.Provider {
	p, err := shmdirect.NewProviderWith(filepath.Join(dir, "app.dagrshm"), "svc", shmdirect.Options{Shards: 3},
		shmdirect.Attr{Key: "service.instance.id", Value: "svc-1"}, shmdirect.Attr{Key: "n", Value: 4})
	if err != nil {
		tb.Fatal(err)
	}
	a, _ := p.Int64Counter("s1", "events", "{event}", shmdirect.Attr{Key: "kind", Value: "like"})
	g, _ := p.Float64Gauge("s2", "heap", "By")
	b, _ := p.Int64Counter("s1", "events", "{event}", shmdirect.Attr{Key: "kind", Value: "post"}, shmdirect.Attr{Key: "ok", Value: true})
	u, _ := p.Int64UpDownCounter("s1", "open", "")
	f, _ := p.Float64Counter("s2", "seconds", "s", shmdirect.Attr{Key: "x", Value: 1.5})
	h, _ := p.Float64Histogram("s1", "duration", "ms", []float64{1, 10}, shmdirect.Attr{Key: "off", Value: false})
	if _, err := p.Float64Histogram("s1", "never", "ms", nil); err != nil { // no recording: count 0, no min / max
		tb.Fatal(err)
	}
	for i := 0; i < extra; i++ {
		c, _ := p.Int64Counter("s3", "extra", "", shmdirect.Attr{Key: "i", Value: i})
		c.Add(int64(i))
	}
	a.Add(3)
	b.Add(0)
	g.Record(12.5)
	u.Add(-4)
	f.Add(0.25)
	for _, v := range []float64{0.5, 5, 500} {
		h.Record(v)
	}
	return p
}

func TestSameAsTheCollectorPath(t *testing.T) {
	dir := t.TempDir()
	defer app(t, dir, 20).Shutdown()
	poll := shmpoll.New(dir)
	defer poll.Close()
	seen := 0
	poll.Poll(func(_ string, s mr.State) {
		seen++
		want, _ := (&pmetric.ProtoMarshaler{}).MarshalMetrics(dagrshmreceiver.ToMetrics(s))
		path := filepath.Join(dir, "m.dagr")
		w, err := spool.Create(path, spool.Metrics)
		if err != nil {
			t.Fatal(err)
		}
		b := Batch(s, 7)
		if err := w.AppendMetrics(b); err != nil {
			t.Fatal(err)
		}
		w.Close()
		r, err := spool.Open(path, spool.Metrics)
		if err != nil {
			t.Fatal(err)
		}
		r.Forward(func(rec spool.Batch) bool {
			md := metricbridge.FromRecord(rec.Record)
			got, _ := (&pmetric.ProtoMarshaler{}).MarshalMetrics(md)
			if !bytes.Equal(got, want) {
				t.Fatalf("not the collector path's batch\n got %x\nwant %x", got, want)
			}
			if int(rec.Count) != md.DataPointCount() || rec.Count != 27 {
				t.Fatalf("count %d, %d points", rec.Count, md.DataPointCount())
			}
			return true
		})
	})
	if seen != 1 {
		t.Fatalf("%d regions", seen)
	}
}
