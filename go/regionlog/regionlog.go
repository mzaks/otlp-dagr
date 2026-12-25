//go:build unix

// Package regionlog turns a snapshot of a shared-memory metrics region into one MetricLog
// batch, without pdata in between (Dagr spec/53 §5). The batch is the one the collector's
// path produces: shmreceiver.ToMetrics, then metricbridge (TestSameAsTheCollectorPath).
package regionlog

import (
	cb "otlpdagr/commonbridge"
	"otlpgen/dagr"
	mr "otlpgen/metricsregion"
	cd "otlpgen/otlpcommondirect"
	d "otlpgen/otlpmetricsdirect"

	"otlpgen/metriclog"
)

type key struct {
	scope, name, unit string
	kind              mr.PointKind
	monotonic         bool
}

type metric struct {
	key
	num  []d.NumberDataPoint
	hist []d.HistogramDataPoint
}

// Batch is s as one batch: a metric per (scope, name, unit, kind, monotonic) in the order the
// points first name it, sums and histograms cumulative from the region's start.
func Batch(s mr.State, received uint64) metriclog.Batch {
	start := cb.NonZero(s.StartUnixNano())
	var scopes []string
	byScope := map[string][]*metric{}
	index := map[key]*metric{}
	n := int(s.PointsLen())
	count := uint32(0)
	var m *metric
	var prev mr.Point
	for i := 0; i < n; i++ {
		p := s.Points(i)
		if p.Kind() > mr.PointKindHistogram {
			continue // a kind this reader does not know
		}
		// a metric's points are usually next to each other: compare in place first
		if m == nil || p.Kind() != m.kind || p.Monotonic() != m.monotonic || string(p.NameBytes()) != string(prev.NameBytes()) ||
			string(p.UnitBytes()) != string(prev.UnitBytes()) || string(p.ScopeBytes()) != string(prev.ScopeBytes()) {
			k := key{p.Scope(), p.Name(), p.Unit(), p.Kind(), p.Monotonic()}
			if m = index[k]; m == nil {
				m = &metric{key: k}
				index[k] = m
				if _, ok := byScope[k.scope]; !ok {
					scopes = append(scopes, k.scope)
				}
				byScope[k.scope] = append(byScope[k.scope], m)
			}
		}
		prev = p
		count++
		if m.kind == mr.PointKindHistogram {
			m.hist = append(m.hist, histPoint(p, start))
		} else {
			m.num = append(m.num, numPoint(p, start))
		}
	}
	sms := make([]d.ScopeMetrics, 0, len(scopes))
	for _, sc := range scopes {
		ms := make([]d.Metric, 0, len(byScope[sc]))
		for _, m := range byScope[sc] {
			ms = append(ms, m.value())
		}
		sms = append(sms, d.ScopeMetrics{Scope: cb.Some(cd.InstrumentationScope{Name: cb.NonEmpty(sc)}), Metrics: cb.Some(ms)})
	}
	return metriclog.Batch{ReceivedUnixNano: received, DataPointCount: count,
		ResourceMetrics: []d.ResourceMetrics{{Resource: cb.Some(resource(s)), ScopeMetrics: cb.OptSlice(sms)}}}
}

func resource(s mr.State) cd.Resource {
	var kv []cd.KeyValue
	named := false
	for i := 0; i < int(s.ResourceLen()); i++ {
		a := s.Resource(i)
		named = named || string(a.KeyBytes()) == "service.name"
		kv = append(kv, attr(a))
	}
	if v := s.Service(); !named && v != "" {
		kv = append(kv, cd.KeyValue{Key: cb.Some("service.name"), Value: cb.Some(cd.AnyValueStringValue(v))})
	}
	return cd.Resource{Attributes: cb.OptSlice(kv)}
}

func (m *metric) value() d.Metric {
	out := d.Metric{Name: cb.NonEmpty(m.name), Unit: cb.NonEmpty(m.unit)}
	cumulative := cb.Some(d.AggregationTemporality(2))
	switch m.kind {
	case mr.PointKindGaugeInt, mr.PointKindGaugeDouble:
		out.Data = cb.Some(d.MetricDataGaugeRef(&d.Gauge{DataPoints: cb.Some(m.num)}))
	case mr.PointKindHistogram:
		out.Data = cb.Some(d.MetricDataHistogramRef(&d.Histogram{DataPoints: cb.Some(m.hist), AggregationTemporality: cumulative}))
	default:
		out.Data = cb.Some(d.MetricDataSumRef(&d.Sum{DataPoints: cb.Some(m.num), AggregationTemporality: cumulative, IsMonotonic: cb.NZ(m.monotonic)}))
	}
	return out
}

func numPoint(p mr.Point, start dagr.Opt[uint64]) d.NumberDataPoint {
	out := d.NumberDataPoint{TimeUnixNano: cb.NonZero(p.TimeUnixNano()), Attributes: attrs(p)}
	if k := p.Kind(); k == mr.PointKindSumInt || k == mr.PointKindSumDouble {
		out.StartTimeUnixNano = start
	}
	if k := p.Kind(); k == mr.PointKindGaugeInt || k == mr.PointKindSumInt {
		out.Value = cb.Some(d.NumberValueAsInt(p.IntValue()))
	} else {
		out.Value = cb.Some(d.NumberValueAsDouble(p.DoubleValue()))
	}
	return out
}

func histPoint(p mr.Point, start dagr.Opt[uint64]) d.HistogramDataPoint {
	out := d.HistogramDataPoint{StartTimeUnixNano: start, TimeUnixNano: cb.NonZero(p.TimeUnixNano()), Attributes: attrs(p),
		Count: cb.NonZero(p.Count()), Sum: cb.Some(p.DoubleValue())}
	bounds := make([]float64, min(int(p.BoundsLen()), 15))
	for j := range bounds {
		bounds[j] = p.Bounds(j)
	}
	counts := make([]uint64, min(int(p.BucketCountsLen()), 16))
	for j := range counts {
		counts[j] = p.BucketCounts(j)
	}
	out.ExplicitBounds, out.BucketCounts = cb.OptSlice(bounds), cb.OptSlice(counts)
	if v, ok := p.Min(); ok {
		out.Min = cb.Some(v)
	}
	if v, ok := p.Max(); ok {
		out.Max = cb.Some(v)
	}
	return out
}

func attrs(p mr.Point) dagr.Opt[[]cd.KeyValue] {
	kv := make([]cd.KeyValue, min(int(p.AttrsLen()), 8))
	for i := range kv {
		kv[i] = attr(p.Attrs(i))
	}
	return cb.OptSlice(kv)
}

func attr(a mr.Attr) cd.KeyValue {
	out := cd.KeyValue{Key: cb.NonEmpty(a.Key())}
	switch a.Kind() {
	case mr.AttrKindInt:
		out.Value = cb.Some(cd.AnyValueIntValue(a.IntValue()))
	case mr.AttrKindDouble:
		out.Value = cb.Some(cd.AnyValueDoubleValue(a.DoubleValue()))
	case mr.AttrKindBool:
		out.Value = cb.Some(cd.AnyValueBoolValue(a.IntValue() != 0))
	default:
		out.Value = cb.Some(cd.AnyValueStringValue(a.StringValue()))
	}
	return out
}
