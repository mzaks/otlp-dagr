package profilemerge

import (
	"bytes"
	"compress/gzip"
	"testing"

	"github.com/google/pprof/profile"

	g "otlpgen/otlpprofiles"
	gr "otlpgen/otlpprofilesgraph"
)

// The merged window three ways (spec/53 §6): pprof's own, OtlpProfiles, OtlpProfilesGraph.
//
//	PROFILES=x.profiles.dagr go test ./profilemerge -run TestSizes -v -bench . -benchmem

func gz(b []byte) int {
	var o bytes.Buffer
	w := gzip.NewWriter(&o)
	w.Write(b)
	w.Close()
	return o.Len()
}

func raw(p *profile.Profile) []byte {
	var o bytes.Buffer
	if err := p.WriteUncompressed(&o); err != nil {
		panic(err)
	}
	return o.Bytes()
}

func TestSizes(t *testing.T) {
	w := spoolWindow(t, 1<<30)
	m := w.merge()
	n, nz, d, dz := 0, 0, 0, 0
	for i, p := range w.src {
		n, nz, d, dz = n+len(raw(p)), nz+gz(raw(p)), d+len(w.recs[i]), dz+gz(w.recs[i])
	}
	t.Logf("%d profiles; merged: %d samples, %d stacks, %d locations, %d functions, %d strings", len(w.src), m.Samples(),
		len(m.stacks.vals)-1, len(m.locs.vals)-1, len(m.fns.vals)-1, len(m.strs.vals))
	t.Logf("window   pprof %d (gz %d)   OtlpProfiles %d (gz %d)", n, nz, d, dz)
	pp, ix, gg := raw(must(profile.Merge(w.src))), m.AppendIndexed(nil), m.AppendGraph(nil)
	t.Logf("merged   pprof %d (gz %d)   OtlpProfiles %d (gz %d)   graph %d (gz %d)", len(pp), gz(pp), len(ix), gz(ix), len(gg), gz(gg))
}

func BenchmarkWindow(b *testing.B) {
	w := spoolWindow(b, 1<<30)
	var raws, gzs [][]byte
	for _, p := range w.src {
		raws = append(raws, raw(p))
		var o bytes.Buffer
		p.Write(&o)
		gzs = append(gzs, o.Bytes())
	}
	pmerge := func(in [][]byte) *profile.Profile {
		ps := make([]*profile.Profile, len(in))
		for i, x := range in {
			ps[i] = must(profile.ParseData(x))
		}
		return must(profile.Merge(ps))
	}
	run := func(name string, fn func()) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				fn()
			}
		})
	}
	m, pm := w.merge(), pmerge(raws)
	run("merge/pprof-gz", func() { pmerge(gzs) })
	run("merge/pprof-raw", func() { pmerge(raws) })
	run("merge/dagr", func() { w.merge() })
	run("write/pprof", func() { raw(pm) })
	run("write/indexed", func() { m.AppendIndexed(nil) })
	run("write/graph", func() { m.AppendGraph(nil) })
	pp, ix, gg := raw(pm), m.AppendIndexed(nil), m.AppendGraph(nil)
	for _, stage := range []string{"", "convert"} {
		s := "all"
		if stage != "" {
			s = stage
		}
		run("flame-stored/pprof/"+s, func() { FlamePprof(must(profile.ParseUncompressed(pp)), stage) })
		run("flame-stored/indexed/"+s, func() { FlameIndexed(must(g.OpenOtlpProfilesUnchecked(ix)), stage) })
		run("flame-stored/graph/"+s, func() { FlameGraph(must(gr.OpenOtlpProfilesGraphUnchecked(gg)), stage) })
		run("flame-memory/pprof/"+s, func() { FlamePprof(pm, stage) })
		run("flame-memory/merger/"+s, func() { m.Flame(stage) })
	}
	run("open-checked/indexed", func() { must(g.OpenOtlpProfiles(ix)) })
	run("open-checked/graph", func() { must(gr.OpenOtlpProfilesGraph(gg)) })
	run("window-to-flame/pprof", func() { FlamePprof(pmerge(raws), "") })
	run("window-to-flame/dagr", func() { w.merge().Flame("") })
}
