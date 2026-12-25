//go:build unix

package shmpoll

import (
	"math"

	mr "otlpgen/metricsregion"
	mv "otlpgen/metricsvalues"
)

// OverlayValues writes a direct-instrument app's live values (package shmdirect) into a
// descriptor snapshot, stamped now: stream i's value slot is values point i. The snapshot
// is the poller's private copy, so a consumer then converts it as it converts an
// exporter's region. Values are read word by word — each atomically, not all at one
// instant (spec/40 §2) — and merged over the app's per-core copies (spec/38 §7.1.1):
// sums, counts and buckets add up, min / max are the extremes, a gauge is copy 0's.
func OverlayValues(s mr.State, copies []mv.Values, now uint64) {
	n := int(s.PointsLen())
	for _, v := range copies { // a stream is registered once every copy has its slot
		n = min(n, v.PointsLen())
	}
	for i := 0; i < n; i++ {
		p := s.Points(i)
		switch p.Kind() {
		case mr.PointKindGaugeInt:
			p.SetIntValue(copies[0].Points(i).IntValue())
		case mr.PointKindGaugeDouble:
			p.SetDoubleValue(copies[0].Points(i).DoubleValue())
		case mr.PointKindSumInt:
			var sum int64
			for _, v := range copies {
				sum += v.Points(i).IntValue()
			}
			p.SetIntValue(sum)
		case mr.PointKindSumDouble:
			var sum float64
			for _, v := range copies {
				sum += v.Points(i).DoubleValue()
			}
			p.SetDoubleValue(sum)
		case mr.PointKindHistogram:
			nb := min(int(p.BucketCountsLen()), 16)
			var c uint64
			var sum float64
			var buckets [16]uint64
			mn, mx := math.Inf(1), math.Inf(-1)
			for _, v := range copies {
				val := v.Points(i)
				c += val.Count()
				sum += val.DoubleValue()
				mn, mx = min(mn, val.Min()), max(mx, val.Max())
				for k := 0; k < nb; k++ {
					buckets[k] += val.Buckets(k)
				}
			}
			for k := 0; k < nb; k++ {
				p.SetBucketCounts(k, buckets[k])
			}
			p.SetCount(c)
			p.SetDoubleValue(sum)
			if c > 0 && !math.IsInf(mn, 0) && !math.IsInf(mx, 0) {
				p.SetMin(mn)
				p.SetMax(mx)
			} else {
				p.ClearMin()
				p.ClearMax()
			}
		}
		p.SetTimeUnixNano(now)
	}
}
