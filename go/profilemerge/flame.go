package profilemerge

import (
	"cmp"
	"slices"

	"github.com/google/pprof/profile"

	"otlpdagr/pprofbridge"
	cg "otlpgen/otlpcommon"
	g "otlpgen/otlpprofiles"
	gr "otlpgen/otlpprofilesgraph"
)

// Frame is a function in a flame graph, under the one that called it.
type Frame struct {
	Name     string
	Value    int64    // of the samples in it and in what it called
	Children []*Frame `json:",omitempty"` // the largest first
}

// flame adds stacks up. Functions are numbers here, whatever the source: what differs between
// the sources is only how a stack and a name are read.
type flame struct {
	nodes []node
	child map[uint64]int32 // parent and function -> node
}
type node struct {
	fn, parent int32
	value      int64
}

func newFlame() *flame { return &flame{nodes: make([]node, 1), child: map[uint64]int32{}} }

// step goes from node at into function fn, adding v to it.
func (f *flame) step(at, fn int32, v int64) int32 {
	k := uint64(uint32(at))<<32 | uint64(uint32(fn))
	n, ok := f.child[k]
	if !ok {
		n = int32(len(f.nodes))
		f.nodes = append(f.nodes, node{fn: fn, parent: at})
		f.child[k] = n
	}
	f.nodes[n].value += v
	return n
}

func (f *flame) root(name func(fn int32) string) *Frame {
	out := make([]Frame, len(f.nodes))
	out[0] = Frame{Name: "all", Value: f.nodes[0].value}
	for i, n := range f.nodes[1:] { // a node comes after its parent
		o := &out[i+1]
		o.Name, o.Value = name(n.fn), n.value
		out[n.parent].Children = append(out[n.parent].Children, o)
	}
	for i := range out {
		slices.SortFunc(out[i].Children, func(a, b *Frame) int {
			return cmp.Or(cmp.Compare(b.Value, a.Value), cmp.Compare(a.Name, b.Name))
		})
	}
	return &out[0]
}

// Stage is the attribute a service's stages are in.
const Stage = "stage"

// Flame is the window's flame graph, read from the merger itself; stage "" is every sample.
func (m *Merger) Flame(stage string) *Frame {
	f := newFlame()
	for _, s := range m.samples.vals[1:] {
		if stage != "" && !slices.ContainsFunc(s.attrs, func(a int32) bool {
			o := m.attrs.vals[a]
			return !o.isInt && m.strs.vals[o.key] == Stage && m.strs.vals[o.str] == stage
		}) {
			continue
		}
		f.nodes[0].value += s.value
		at, st := int32(0), m.stacks.vals[s.stack]
		for i := len(st) - 1; i >= 0; i-- {
			lines := m.locs.vals[st[i]].lines
			for k := len(lines) - 1; k >= 0; k-- { // inlined calls: the last line is the caller
				at = f.step(at, lines[k].fn, s.value)
			}
		}
	}
	return f.root(func(fn int32) string { return m.strs.vals[m.fns.vals[fn].name] })
}

// Stages is the window's value by stage; "" is what carries none.
func (m *Merger) Stages() map[string]int64 {
	out := map[string]int64{}
	for _, s := range m.samples.vals[1:] {
		name := ""
		for _, a := range s.attrs {
			if o := m.attrs.vals[a]; !o.isInt && m.strs.vals[o.key] == Stage {
				name = m.strs.vals[o.str]
			}
		}
		out[name] += s.value
	}
	return out
}

// FlameGraph reads the flame graph out of an OtlpProfilesGraph, following references. What a
// location calls is read once: the graph stores it once, so its position is its identity.
func FlameGraph(root gr.ProfilesDataAccessor, stage string) *Frame {
	f := newFlame()
	type span struct{ from, to int32 }
	var frames []int32            // every location's functions, the caller first
	at := map[int]span{}          // a location's position -> its part of frames
	fnAt := map[int]int32{}       // a function's position -> its number
	var fns []gr.FunctionAccessor // by number
	stageAt := map[int]bool{}     // an attribute's position -> is it the stage asked for
	var stack []gr.LocationAccessor
	for rp := range root.ResourceProfilesAll() {
		for sp := range rp.ScopeProfilesAll() {
			for p := range sp.ProfilesAll() {
				for s := range p.SamplesAll() {
					if stage != "" {
						hit := false
						for a := range s.AttributesAll() {
							is, ok := stageAt[a.BufferPos()]
							if !ok {
								k, _ := a.Key()
								v, has := a.Value()
								is = k == Stage && has && v.Tag() == gr.AnyValueTagStringValue && v.StringValue() == stage
								stageAt[a.BufferPos()] = is
							}
							hit = hit || is
						}
						if !hit {
							continue
						}
					}
					var v int64
					for x := range s.ValuesAll() {
						v += x
					}
					f.nodes[0].value += v
					st, ok := s.Stack()
					if !ok {
						continue
					}
					stack = stack[:0]
					for it := st.LocationsIter(); ; {
						l, ok := it.Next()
						if !ok {
							break
						}
						stack = append(stack, l)
					}
					cur := int32(0)
					for i := len(stack) - 1; i >= 0; i-- {
						l := stack[i]
						sp, ok := at[l.BufferPos()]
						if !ok {
							sp.from = int32(len(frames))
							for ln := range l.LinesAll() {
								if fn, ok := ln.Function(); ok {
									n, ok := fnAt[fn.BufferPos()]
									if !ok {
										n = int32(len(fns))
										fns = append(fns, fn)
										fnAt[fn.BufferPos()] = n
									}
									frames = append(frames, n)
								}
							}
							sp.to = int32(len(frames))
							slices.Reverse(frames[sp.from:sp.to])
							at[l.BufferPos()] = sp
						}
						for _, fn := range frames[sp.from:sp.to] {
							cur = f.step(cur, fn, v)
						}
					}
				}
			}
		}
	}
	return f.root(func(fn int32) string { n, _ := fns[fn].Name(); return n })
}

// FlameIndexed reads it out of an OtlpProfiles graph, following indices.
func FlameIndexed(root g.ProfilesDataAccessor, stage string) *Frame {
	f := newFlame()
	dict := pprofbridge.NewDict(root.Dictionary())
	frames := make([][]int32, len(dict.Locations))
	want := int32(-1)
	for i, a := range dict.Attrs {
		if v, ok := a.Value(); ok && dict.S(a.KeyStrindex()) == Stage && v.Tag() == cg.AnyValueTagStringValue && v.StringValue() == stage {
			want = int32(i)
		}
	}
	var stack []int32
	for rp := range root.ResourceProfilesAll() {
		for sp := range rp.ScopeProfilesAll() {
			for p := range sp.ProfilesAll() {
				for it := p.SamplesIter(); ; {
					s, ok := it.Next()
					if !ok {
						break
					}
					if stage != "" {
						hit := false
						for a := range s.AttributeIndicesAll() {
							hit = hit || a == want
						}
						if !hit {
							continue
						}
					}
					var v int64
					for x := range s.ValuesAll() {
						v += x
					}
					f.nodes[0].value += v
					si, _ := s.StackIndex()
					st, ok := pprofbridge.At(dict.Stacks, si)
					if !ok {
						continue
					}
					stack = st.LocationIndicesAppendTo(stack[:0])
					cur := int32(0)
					for i := len(stack) - 1; i >= 0; i-- {
						l, ok := pprofbridge.At(dict.Locations, stack[i])
						if !ok {
							continue
						}
						if frames[stack[i]] == nil {
							fs := []int32{}
							for ln := range l.LinesAll() {
								fi, _ := ln.FunctionIndex()
								if _, ok := pprofbridge.At(dict.Functions, fi); ok {
									fs = append(fs, fi)
								}
							}
							slices.Reverse(fs)
							frames[stack[i]] = fs
						}
						for _, fn := range frames[stack[i]] {
							cur = f.step(cur, fn, v)
						}
					}
				}
			}
		}
	}
	return f.root(func(fn int32) string { return dict.S(dict.Functions[fn].NameStrindex()) })
}

// FlamePprof reads it out of a pprof profile: the baseline.
func FlamePprof(p *profile.Profile, stage string) *Frame {
	f := newFlame()
	names := make([]string, len(p.Function)+1)
	for _, fn := range p.Function {
		names[fn.ID] = fn.Name
	}
	for _, s := range p.Sample {
		if stage != "" && !slices.Contains(s.Label[Stage], stage) {
			continue
		}
		v := s.Value[len(s.Value)-1]
		f.nodes[0].value += v
		cur := int32(0)
		for i := len(s.Location) - 1; i >= 0; i-- {
			for k := len(s.Location[i].Line) - 1; k >= 0; k-- {
				cur = f.step(cur, int32(s.Location[i].Line[k].Function.ID), v)
			}
		}
	}
	return f.root(func(fn int32) string { return names[fn] })
}
