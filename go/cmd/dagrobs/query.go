//go:build unix

package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"hash/fnv"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"otlpdagr/metricbridge"
	"otlpdagr/pdatabridge"
	"otlpdagr/spool"
	"otlpdagr/store"
)

func countSpans(path string) (n int) {
	if strings.HasSuffix(path, ".dagr") {
		m, err := spool.Map(path, spool.Traces)
		check(err)
		n, _, err = store.NewQuery(m.Reader).SpanCount()
		check(err)
		return n
	}
	recs, _ := protoRecords(path)
	for _, r := range recs {
		td, err := (&ptrace.ProtoUnmarshaler{}).UnmarshalTraces(r)
		check(err)
		n += td.SpanCount()
	}
	return n
}

// queryBench times three queries on a Dagr spool and on a collector's OTLP file (fileexporter,
// format proto: 4-byte big-endian length, request). The two must hold the same spans. The
// protobuf side gets an index of its records for free, so "last N" decodes only what it needs.
func queryBench(args []string) {
	fs := flag.NewFlagSet("query", flag.ExitOnError)
	dagrPath := fs.String("traces", "", "a SpanLog spool")
	protoPath := fs.String("proto", "", "a collector's file (default: the spool's own batches, re-encoded)")
	window := fs.Int("window", 100000, "tail sampling: the newest N spans")
	identity := fs.Bool("identity", false, "print a digest of each file's spans without their times, and stop")
	count := fs.Bool("count", false, "print how many spans the files given as arguments hold, Dagr or protobuf, and stop")
	fs.Parse(args)
	if *count {
		for _, path := range fs.Args() {
			fmt.Println(countSpans(path), path)
		}
		return
	}

	m, err := spool.Map(*dagrPath, spool.Traces)
	check(err)
	q := store.NewQuery(m.Reader)
	total, batches, err := q.SpanCount()
	check(err)
	fmt.Printf("dagr: %d spans, %d batches, %.1f B/span\n", total, batches, float64(len(m.Bytes()))/float64(total))

	if *identity {
		fmt.Printf("  digest %016x\n", digest(func(fn func(ptrace.Traces)) {
			check(m.Forward(func(b spool.Batch) bool { fn(pdatabridge.FromRecord(b.Record)); return true }))
		}))
		if *protoPath != "" {
			recs, _ := protoRecords(*protoPath)
			fmt.Printf("  digest %016x (%s)\n", digest(func(fn func(ptrace.Traces)) {
				for _, r := range recs {
					td, err := (&ptrace.ProtoUnmarshaler{}).UnmarshalTraces(r)
					check(err)
					fn(td)
				}
			}), *protoPath)
		}
		return
	}

	// a trace from the middle of the spool
	var id [16]byte
	n := 0
	check(q.LastSpans(total/2, func(s store.Span) bool {
		if n++; n == total/2 {
			t, _ := s.Acc.TraceID()
			copy(id[:], t)
		}
		return true
	}))

	type answer struct{ a, b uint64 }
	run := func(name string, f func() answer) answer {
		var got answer
		r := testing.Benchmark(func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				got = f()
			}
		})
		fmt.Printf("  %-28s %12.1f us %10d allocs %12d B\n", name, float64(r.NsPerOp())/1e3, r.AllocsPerOp(), r.AllocedBytesPerOp())
		return got
	}
	last := func() (a answer) {
		q.LastSpans(500, func(s store.Span) bool {
			st, _ := s.Acc.StartTimeUnixNano()
			en, _ := s.Acc.EndTimeUnixNano()
			nm, _ := s.Acc.NameBytes()
			a.a += en - st
			a.b += uint64(len(nm))
			return true
		})
		return
	}
	byID := func() (a answer) {
		q.Scan(func(s store.Span) bool {
			if t, _ := s.Acc.TraceID(); string(t) == string(id[:]) {
				st, _ := s.Acc.StartTimeUnixNano()
				a.a += st
				a.b++
			}
			return true
		})
		return
	}
	slowest := func(sums func(yield func(store.Summary) bool)) (a answer) {
		for s := range sums {
			a.a += s.DurationNanos()
			a.b++
		}
		return
	}
	sm := store.Sampler{Window: store.Window{MaxSpans: *window}}
	sample := func() answer {
		return slowest(func(yield func(store.Summary) bool) {
			sm.Policy = func(s store.Summary) bool { yield(s); return false }
			_, err := sm.Decide(q, 1<<62)
			check(err)
		})
	}
	d1, d2, d3 := run("last 500 spans", last), run("one trace by ID", byID), run("summarise the window", sample)

	var recs [][]byte
	size := 0
	if *protoPath != "" {
		recs, size = protoRecords(*protoPath)
	} else { // the same batches, as the collector's file would hold them
		check(m.Forward(func(b spool.Batch) bool {
			r, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(pdatabridge.FromRecord(b.Record))
			check(err)
			recs = append(recs, r)
			size += 4 + len(r)
			return true
		}))
	}
	// newest first, like the spool's walk; fn returns false to stop
	walk := func(fn func(ptrace.Span) bool) {
		for r := len(recs) - 1; r >= 0; r-- {
			td, err := (&ptrace.ProtoUnmarshaler{}).UnmarshalTraces(recs[r])
			check(err)
			for i := td.ResourceSpans().Len() - 1; i >= 0; i-- {
				rs := td.ResourceSpans().At(i)
				for j := rs.ScopeSpans().Len() - 1; j >= 0; j-- {
					sp := rs.ScopeSpans().At(j).Spans()
					for k := sp.Len() - 1; k >= 0; k-- {
						if !fn(sp.At(k)) {
							return
						}
					}
				}
			}
		}
	}
	pn := 0
	walk(func(ptrace.Span) bool { pn++; return true })
	fmt.Printf("protobuf: %d spans, %d batches, %.1f B/span\n", pn, len(recs), float64(size)/float64(pn))
	p1 := run("last 500 spans", func() (a answer) {
		n := 0
		walk(func(s ptrace.Span) bool {
			a.a += uint64(s.EndTimestamp() - s.StartTimestamp())
			a.b += uint64(len(s.Name()))
			n++
			return n < 500
		})
		return
	})
	p2 := run("one trace by ID", func() (a answer) {
		walk(func(s ptrace.Span) bool {
			if [16]byte(s.TraceID()) == id {
				a.a += uint64(s.StartTimestamp())
				a.b++
			}
			return true
		})
		return
	})
	p3 := run("summarise the window", func() answer {
		type sum struct{ first, last uint64 }
		idx := map[[16]byte]*sum{}
		n := 0
		walk(func(s ptrace.Span) bool {
			st, en := uint64(s.StartTimestamp()), uint64(s.EndTimestamp())
			t := idx[s.TraceID()]
			if t == nil {
				t = &sum{st, en}
				idx[s.TraceID()] = t
			}
			t.first, t.last = min(t.first, st), max(t.last, en)
			n++
			return n < *window
		})
		var a answer
		for _, t := range idx {
			a.a += t.last - t.first
			a.b++
		}
		return a
	})
	if *protoPath != "" {
		fmt.Println("(another run's file: its times differ, so the answers are not compared)")
	} else if d1 != p1 || d2 != p2 || d3 != p3 {
		fmt.Printf("ANSWERS DIFFER: %v %v / %v %v / %v %v\n", d1, p1, d2, p2, d3, p3)
	} else {
		fmt.Println("same answers on both")
	}
}

// protoRecords is the requests in a collector's file, and the file's size.
func protoRecords(path string) (recs [][]byte, size int) {
	file, err := os.ReadFile(path)
	check(err)
	for p := 0; p+4 <= len(file); {
		k := int(binary.BigEndian.Uint32(file[p:]))
		if p+4+k > len(file) {
			break
		}
		recs = append(recs, file[p+4:p+4+k])
		p += 4 + k
	}
	return recs, len(file)
}

// digest is the same for two files with the same spans, whatever their order and their times
// ("seal" spans, whose IDs come from the clock, are left out).
func digest(each func(func(ptrace.Traces))) (sum uint64) {
	each(func(td ptrace.Traces) {
		for _, rs := range td.ResourceSpans().All() {
			for _, ss := range rs.ScopeSpans().All() {
				for _, s := range ss.Spans().All() {
					if s.Name() == "seal" {
						continue
					}
					h := fnv.New64a()
					fmt.Fprint(h, s.TraceID(), s.SpanID(), s.ParentSpanID(), s.Name(), s.Kind(), s.Status().Code(), ss.Scope().Name())
					for k, v := range s.Attributes().All() {
						fmt.Fprint(h, k, v.Type(), v.AsString())
					}
					for _, l := range s.Links().All() {
						fmt.Fprint(h, l.TraceID(), l.SpanID())
					}
					sum += h.Sum64()
				}
			}
		}
	})
	return sum
}

// lastMetrics prints the newest value of every stream in a MetricLog spool or in a
// collector's file, in one form for both.
func lastMetrics(path string) {
	last := map[string]string{}
	each := func(md pmetric.Metrics) {
		for _, rm := range md.ResourceMetrics().All() {
			for _, sm := range rm.ScopeMetrics().All() {
				for _, m := range sm.Metrics().All() {
					num := func(ps pmetric.NumberDataPointSlice) {
						for _, p := range ps.All() {
							v := p.DoubleValue()
							if p.ValueType() == pmetric.NumberDataPointValueTypeInt {
								v = float64(p.IntValue())
							}
							last[fmt.Sprint(m.Name(), p.Attributes().AsRaw(), " ", m.Unit())] = fmt.Sprint(v)
						}
					}
					switch m.Type() {
					case pmetric.MetricTypeSum:
						num(m.Sum().DataPoints())
					case pmetric.MetricTypeGauge:
						num(m.Gauge().DataPoints())
					case pmetric.MetricTypeHistogram:
						for _, p := range m.Histogram().DataPoints().All() {
							last[fmt.Sprint(m.Name(), p.Attributes().AsRaw(), " ", m.Unit())] = fmt.Sprintf("count %d, mean %.1f", p.Count(), p.Sum()/float64(max(1, p.Count())))
						}
					}
				}
			}
		}
	}
	if r, err := spool.Open(path, spool.Metrics); err == nil {
		check(r.Forward(func(b spool.Batch) bool { each(metricbridge.FromRecord(b.Record)); return true }))
	} else {
		recs, _ := protoRecords(path)
		for _, r := range recs {
			md, err := (&pmetric.ProtoUnmarshaler{}).UnmarshalMetrics(r)
			check(err)
			each(md)
		}
	}
	keys := slices.Sorted(maps.Keys(last))
	for _, k := range keys {
		fmt.Printf("%-40s %s\n", k, last[k])
	}
}
