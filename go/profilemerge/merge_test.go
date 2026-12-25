package profilemerge

import (
	"bytes"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/google/pprof/profile"

	cb "otlpdagr/commonbridge"
	"otlpdagr/internal/fixture"
	"otlpdagr/pprofbridge"
	"otlpdagr/spool"
	"otlpdagr/store"
	g "otlpgen/otlpprofiles"
	d "otlpgen/otlpprofilesdirect"
	gr "otlpgen/otlpprofilesgraph"
)

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func toBytes(p *profile.Profile) []byte {
	v, dict, err := pprofbridge.FromPprof(p, 0)
	if err != nil {
		panic(err)
	}
	return d.BuildOtlpProfiles(d.ProfilesData{Dictionary: cb.Some(dict), ResourceProfiles: cb.Some([]d.ResourceProfiles{{
		ScopeProfiles: cb.Some([]d.ScopeProfiles{{Profiles: cb.Some([]d.Profile{v})}})}})})
}

func each(root g.ProfilesDataAccessor, fn func(g.ProfileAccessor, *pprofbridge.Dict)) {
	dict := pprofbridge.NewDict(root.Dictionary())
	for rp := range root.ResourceProfilesAll() {
		for sp := range rp.ScopeProfilesAll() {
			for p := range sp.ProfilesAll() {
				fn(p, dict)
			}
		}
	}
}

func toPprof(b []byte) (out *profile.Profile) {
	each(must(g.OpenOtlpProfiles(b)), func(p g.ProfileAccessor, dict *pprofbridge.Dict) { out = pprofbridge.ToPprof(p, dict) })
	return out
}

// canon is everything a profile says, with its IDs and order gone.
func canon(p *profile.Profile) []string {
	out := []string{fmt.Sprint(p.SampleType[0].Type, p.SampleType[0].Unit, p.PeriodType, p.Period, p.TimeNanos)}
	for _, s := range p.Sample {
		var b strings.Builder
		for _, l := range s.Location {
			fmt.Fprintf(&b, "%x", l.Address)
			if m := l.Mapping; m != nil {
				fmt.Fprint(&b, " in ", m.Start, m.Limit, m.Offset, m.File, m.BuildID)
			}
			for _, ln := range l.Line {
				f := ln.Function
				fmt.Fprint(&b, " ", f.Name, f.SystemName, f.Filename, f.StartLine, ln.Line, ln.Column)
			}
			b.WriteByte('|')
		}
		for k, v := range s.Label { // a label's values are a set in OTLP: attributes have no order
			v = slices.Clone(v)
			slices.Sort(v)
			s.Label[k] = v
		}
		fmt.Fprint(&b, s.Value, len(s.Label), s.Label, len(s.NumLabel), s.NumLabel, s.NumUnit)
		out = append(out, b.String())
	}
	slices.Sort(out)
	return out
}

func same(t *testing.T, what string, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d entries, want %d", what, len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s: entry %d\n got %s\nwant %s", what, i, got[i], want[i])
		}
	}
}

func TestPprofRoundTrip(t *testing.T) {
	p := fixture.Pprof(1, 0, 300)
	b := toBytes(p)
	back := toPprof(b)
	if err := back.CheckValid(); err != nil {
		t.Fatal(err)
	}
	same(t, "round trip", canon(back), canon(p))
	if back.DurationNanos != p.DurationNanos {
		t.Error("the duration changed")
	}
	if !bytes.Equal(b, toBytes(fixture.Pprof(1, 0, 300))) {
		t.Error("the same profile gave other bytes")
	}
}

type window struct {
	src  []*profile.Profile // as the baseline gets them
	recs [][]byte           // the same, as OtlpProfiles graphs
}

func (w window) merge() *Merger {
	m := New()
	for _, b := range w.recs {
		root, _ := g.OpenOtlpProfilesUnchecked(b)
		each(root, m.Add)
	}
	return m
}

func fixtures() window {
	var w window
	for i := int64(0); i < 12; i++ {
		p := fixture.Pprof(i, uint64(i%3)*0x10000, 200) // three runs, each loaded at another address
		w.src = append(w.src, p)
		w.recs = append(w.recs, toBytes(p))
	}
	return w
}

func gate(t *testing.T, w window) {
	m := w.merge()
	want := must(profile.Merge(w.src))
	idx, graph := m.AppendIndexed(nil), m.AppendGraph(nil)
	same(t, "merged", canon(toPprof(idx)), canon(want))
	if m.Samples() != len(want.Sample) || len(m.fns.vals)-1 != len(want.Function) || len(m.locs.vals)-1 != len(want.Location) || len(m.maps.vals)-1 != len(want.Mapping) {
		t.Errorf("%d samples, %d functions, %d locations, %d mappings; pprof has %d, %d, %d, %d", m.Samples(), len(m.fns.vals)-1, len(m.locs.vals)-1,
			len(m.maps.vals)-1, len(want.Sample), len(want.Function), len(want.Location), len(want.Mapping))
	}
	ix, gg := must(g.OpenOtlpProfiles(idx)), must(gr.OpenOtlpProfilesGraph(graph))
	a, err := gr.RestoreOtlpProfilesGraph(graph)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for range a.AllFunction() {
		n++
	}
	for range a.AllLocation() {
		n++
	}
	if n != len(want.Function)+len(want.Location) {
		t.Errorf("the graph stores %d functions and locations, want %d: something is stored twice", n, len(want.Function)+len(want.Location))
	}
	for stage := range m.Stages() {
		f := FlamePprof(want, stage)
		if stage != "" && (f.Value == 0 || len(f.Children) == 0) {
			t.Fatalf("stage %q: an empty flame graph", stage)
		}
		for what, got := range map[string]*Frame{"merger": m.Flame(stage), "graph": FlameGraph(gg, stage), "indexed": FlameIndexed(ix, stage)} {
			if !reflect.DeepEqual(got, f) {
				t.Errorf("stage %q: the %s flame graph differs from pprof's", stage, what)
			}
		}
	}
}

func TestMergeIsPprofs(t *testing.T) { gate(t, fixtures()) }

// What the readers accept, the merge survives: indices are not checked by Open.
func TestHostileProfiles(t *testing.T) {
	b := toBytes(fixture.Pprof(1, 0, 8))
	accepted, refused := 0, 0
	for i := range b {
		for _, v := range []byte{0, 1, 0x7f, 0x80, 0xff, b[i] + 1} {
			old := b[i]
			b[i] = v
			if root, err := g.OpenOtlpProfiles(b); err != nil {
				refused++
			} else {
				accepted++
				m := New()
				each(root, m.Add)
				each(root, func(p g.ProfileAccessor, dict *pprofbridge.Dict) { pprofbridge.ToPprof(p, dict) })
				FlameIndexed(root, "read")
				want := m.Flame("")
				if got := FlameGraph(must(gr.OpenOtlpProfilesGraph(m.AppendGraph(nil))), ""); !reflect.DeepEqual(got, want) {
					t.Fatalf("byte %d = %d: the merged graph says something else than the merger", i, v)
				}
			}
			b[i] = old
		}
	}
	if accepted == 0 || refused == 0 {
		t.Fatalf("%d accepted, %d refused: the sweep tested nothing", accepted, refused)
	}
}

// spoolWindow is a real window: the newest n profiles of the spool in PROFILES.
func spoolWindow(tb testing.TB, n int) window {
	path := os.Getenv("PROFILES")
	if path == "" {
		tb.Skip("PROFILES names no spool")
	}
	var w window
	if err := store.Profiles(must(spool.Open(path, spool.Profiles)), true, func(p store.Profile) bool {
		w.src = append(w.src, pprofbridge.ToPprof(p.ProfileAccessor, p.Dict))
		return len(w.src) < n
	}); err != nil {
		tb.Fatal(err)
	}
	slices.Reverse(w.src)
	for _, p := range w.src {
		w.recs = append(w.recs, toBytes(p))
	}
	return w
}

func TestRealWindow(t *testing.T) { gate(t, spoolWindow(t, 1<<30)) }

func TestDeepStackIsCut(t *testing.T) {
	p := fixture.Pprof(1, 0, 1)
	s := p.Sample[0]
	s.Location = nil
	for range 5000 {
		s.Location = append(s.Location, p.Location[0]) // one function
	}
	m := New()
	each(must(g.OpenOtlpProfiles(toBytes(p))), m.Add)
	depth := 0
	for f := m.Flame(""); len(f.Children) > 0; f = f.Children[0] {
		depth++
	}
	if depth != MaxDepth || m.Cut != 1 {
		t.Errorf("depth %d, %d cut", depth, m.Cut)
	}
}
