// Package pprofbridge converts between pprof profiles, which is what the Go runtime writes, and
// OTLP profiles on Dagr (Dagr spec/53 §6). It goes through no pdata.
package pprofbridge

import (
	"fmt"
	"slices"

	"github.com/google/pprof/profile"

	cb "otlpdagr/commonbridge"
	"otlpgen/dagr"
	cg "otlpgen/otlpcommon"
	cd "otlpgen/otlpcommondirect"
	g "otlpgen/otlpprofiles"
	d "otlpgen/otlpprofilesdirect"
)

// BuildID is the mapping attribute that holds pprof's build ID.
const BuildID = "process.executable.build_id.gnu"

// tables builds a ProfilesDictionary. Entry 0 of every table is its zero value.
type tables struct {
	d     d.ProfilesDictionary
	strs  []string
	str   map[string]int32
	attrs []d.KeyValueAndUnit
	attr  map[string]int32
}

func (t *tables) s(v string) dagr.Opt[int32] {
	if v == "" {
		return dagr.Opt[int32]{}
	}
	i, ok := t.str[v]
	if !ok {
		i = int32(len(t.strs))
		t.strs = append(t.strs, v)
		t.str[v] = i
	}
	return cb.Some(i)
}

func (t *tables) kv(id, key, unit string, v cd.AnyValueValue) int32 {
	id = key + "\x00" + unit + "\x00" + id
	i, ok := t.attr[id]
	if !ok {
		i = int32(len(t.attrs))
		t.attrs = append(t.attrs, d.KeyValueAndUnit{KeyStrindex: t.s(key), Value: cb.Some(v), UnitStrindex: t.s(unit)})
		t.attr[id] = i
	}
	return i
}

func (t *tables) text(key, v string) int32 { return t.kv("s"+v, key, "", cd.AnyValueStringValue(v)) }

// FromPprof is one of p's sample types (an index into p.SampleType) as an OTLP profile and the
// dictionary it points into. An OTLP profile has one sample type where pprof's has several; of a
// Go CPU profile's two, nanoseconds are the count times the period, so nothing is lost. pprof's
// comments, its drop and keep expressions and the folded mark of a location have no OTLP field.
func FromPprof(p *profile.Profile, value int) (d.Profile, d.ProfilesDictionary, error) {
	if value < 0 || value >= len(p.SampleType) {
		return d.Profile{}, d.ProfilesDictionary{}, fmt.Errorf("pprofbridge: no sample type %d of %d", value, len(p.SampleType))
	}
	t := &tables{strs: []string{""}, str: map[string]int32{}, attrs: make([]d.KeyValueAndUnit, 1), attr: map[string]int32{}}
	maps := make([]d.Mapping, 1, 1+len(p.Mapping))
	mapAt := make(map[*profile.Mapping]int32, len(p.Mapping))
	for _, m := range p.Mapping {
		mapAt[m] = int32(len(maps))
		o := d.Mapping{MemoryStart: cb.NonZero(m.Start), MemoryLimit: cb.NonZero(m.Limit), FileOffset: cb.NonZero(m.Offset), FilenameStrindex: t.s(m.File)}
		if m.BuildID != "" {
			o.AttributeIndices = cb.Some([]int32{t.text(BuildID, m.BuildID)})
		}
		maps = append(maps, o)
	}
	fns := make([]d.Function, 1, 1+len(p.Function))
	fnAt := make(map[*profile.Function]int32, len(p.Function))
	for _, f := range p.Function {
		fnAt[f] = int32(len(fns))
		fns = append(fns, d.Function{NameStrindex: t.s(f.Name), SystemNameStrindex: t.s(f.SystemName), FilenameStrindex: t.s(f.Filename), StartLine: cb.NZ(f.StartLine)})
	}
	locs := make([]d.Location, 1, 1+len(p.Location))
	locAt := make(map[*profile.Location]int32, len(p.Location))
	for _, l := range p.Location {
		locAt[l] = int32(len(locs))
		lines := make([]d.Line, len(l.Line))
		for i, ln := range l.Line {
			lines[i] = d.Line{FunctionIndex: cb.NZ(fnAt[ln.Function]), Line: cb.NZ(ln.Line), Column: cb.NZ(ln.Column)}
		}
		locs = append(locs, d.Location{MappingIndex: cb.NZ(mapAt[l.Mapping]), Address: cb.NonZero(l.Address), Lines: cb.OptSlice(lines)})
	}
	stacks := make([]d.Stack, 1, 1+len(p.Sample))
	stackAt := map[string]int32{}
	var key []byte
	samples := make([]d.Sample, 0, len(p.Sample))
	for _, s := range p.Sample {
		idx := make([]int32, len(s.Location))
		key = key[:0]
		for i, l := range s.Location {
			idx[i] = locAt[l]
			key = fmt.Appendf(key, "%d,", idx[i])
		}
		st, ok := stackAt[string(key)]
		if !ok && len(idx) > 0 {
			st = int32(len(stacks))
			stackAt[string(key)] = st
			stacks = append(stacks, d.Stack{LocationIndices: cb.Some(idx)})
		}
		var attrs []int32
		for k, vs := range s.Label {
			for _, v := range vs {
				attrs = append(attrs, t.text(k, v))
			}
		}
		for k, vs := range s.NumLabel {
			for i, v := range vs {
				unit := ""
				if u := s.NumUnit[k]; i < len(u) {
					unit = u[i]
				}
				attrs = append(attrs, t.kv(fmt.Sprintf("i%d", v), k, unit, cd.AnyValueIntValue(v)))
			}
		}
		slices.Sort(attrs) // the labels are maps: the same profile must give the same bytes
		samples = append(samples, d.Sample{StackIndex: cb.NZ(st), AttributeIndices: cb.OptSlice(attrs), Values: cb.Some([]int64{s.Value[value]})})
	}
	vt := func(v *profile.ValueType) dagr.Opt[d.ValueType] {
		if v == nil {
			return dagr.Opt[d.ValueType]{}
		}
		return cb.Some(d.ValueType{TypeStrindex: t.s(v.Type), UnitStrindex: t.s(v.Unit)})
	}
	out := d.Profile{SampleType: vt(p.SampleType[value]), PeriodType: vt(p.PeriodType), Period: cb.NZ(p.Period), Samples: cb.Some(samples),
		TimeUnixNano: cb.NonZero(uint64(p.TimeNanos)), DurationNano: cb.NonZero(uint64(p.DurationNanos))}
	return out, d.ProfilesDictionary{MappingTable: cb.Some(maps), LocationTable: cb.Some(locs), FunctionTable: cb.Some(fns),
		LinkTable: cb.Some(make([]d.Link, 1)), StringTable: cb.Some(t.strs), AttributeTable: cb.Some(t.attrs), StackTable: cb.Some(stacks)}, nil
}

// Dict is a ProfilesDictionary with its tables indexed: a packed array has no offsets, so a
// reader that follows indices walks each table once. It borrows the buffer. An index out of
// range reads as entry 0, the zero value.
type Dict struct {
	Strings   []string
	Mappings  []g.MappingAccessor
	Locations []g.LocationAccessor
	Functions []g.FunctionAccessor
	Attrs     []g.KeyValueAndUnitAccessor
	Stacks    []g.StackAccessor
}

// With ok false there is no dictionary, and nothing is found in it.
func NewDict(a g.ProfilesDictionaryAccessor, ok bool) *Dict {
	if !ok {
		return &Dict{}
	}
	return &Dict{Strings: slices.Collect(a.StringTableAll()), Mappings: slices.Collect(a.MappingTableAll()), Locations: slices.Collect(a.LocationTableAll()),
		Functions: slices.Collect(a.FunctionTableAll()), Attrs: slices.Collect(a.AttributeTableAll()), Stacks: slices.Collect(a.StackTableAll())}
}

// At is t[i], and whether i names an entry other than the zero one.
func At[T any](t []T, i int32) (v T, ok bool) {
	if i <= 0 || int(i) >= len(t) {
		return v, false
	}
	return t[i], true
}

// S is string i; absent and out of range are "".
func (d *Dict) S(i int32, _ bool) string { v, _ := At(d.Strings, i); return v }

// ToPprof is the way back, for `go tool pprof` and every other tool that reads its format.
func ToPprof(p g.ProfileAccessor, dict *Dict) *profile.Profile {
	vt := func(v g.ValueTypeAccessor, ok bool) *profile.ValueType {
		if !ok {
			return &profile.ValueType{}
		}
		return &profile.ValueType{Type: dict.S(v.TypeStrindex()), Unit: dict.S(v.UnitStrindex())}
	}
	out := &profile.Profile{SampleType: []*profile.ValueType{vt(p.SampleType())}, PeriodType: vt(p.PeriodType())}
	out.Period, _ = p.Period()
	at, _ := p.TimeUnixNano()
	dur, _ := p.DurationNano()
	out.TimeNanos, out.DurationNanos = int64(at), int64(dur)
	maps := make([]*profile.Mapping, len(dict.Mappings))
	for i := 1; i < len(maps); i++ {
		a := dict.Mappings[i]
		m := &profile.Mapping{ID: uint64(i), File: dict.S(a.FilenameStrindex())}
		m.Start, _ = a.MemoryStart()
		m.Limit, _ = a.MemoryLimit()
		m.Offset, _ = a.FileOffset()
		for k := range a.AttributeIndicesAll() {
			if kv, ok := At(dict.Attrs, k); ok && dict.S(kv.KeyStrindex()) == BuildID {
				if v, ok := kv.Value(); ok && v.Tag() == cg.AnyValueTagStringValue {
					m.BuildID = v.StringValue()
				}
			}
		}
		maps[i] = m
		out.Mapping = append(out.Mapping, m)
	}
	fns := make([]*profile.Function, len(dict.Functions))
	for i := 1; i < len(fns); i++ {
		a := dict.Functions[i]
		f := &profile.Function{ID: uint64(i), Name: dict.S(a.NameStrindex()), SystemName: dict.S(a.SystemNameStrindex()), Filename: dict.S(a.FilenameStrindex())}
		f.StartLine, _ = a.StartLine()
		fns[i] = f
		out.Function = append(out.Function, f)
	}
	locs := make([]*profile.Location, len(dict.Locations))
	for i := 1; i < len(locs); i++ {
		a := dict.Locations[i]
		l := &profile.Location{ID: uint64(i)}
		l.Address, _ = a.Address()
		mi, _ := a.MappingIndex()
		l.Mapping, _ = At(maps, mi)
		for ln := range a.LinesAll() {
			fi, _ := ln.FunctionIndex()
			if f, ok := At(fns, fi); ok { // pprof refuses a line without a function
				n, _ := ln.Line()
				c, _ := ln.Column()
				l.Line = append(l.Line, profile.Line{Function: f, Line: n, Column: c})
			}
		}
		locs[i] = l
		out.Location = append(out.Location, l)
	}
	for s := range p.SamplesAll() {
		o := &profile.Sample{Value: []int64{0}}
		for v := range s.ValuesAll() {
			o.Value[0] += v // OTLP: one value a timestamp; pprof: their sum
		}
		si, _ := s.StackIndex()
		if st, ok := At(dict.Stacks, si); ok {
			for li := range st.LocationIndicesAll() {
				if l, ok := At(locs, li); ok {
					o.Location = append(o.Location, l)
				}
			}
		}
		for k := range s.AttributeIndicesAll() {
			kv, ok := At(dict.Attrs, k)
			if !ok {
				continue
			}
			v, ok := kv.Value()
			if !ok {
				continue
			}
			name := dict.S(kv.KeyStrindex())
			switch v.Tag() {
			case cg.AnyValueTagStringValue:
				if o.Label == nil {
					o.Label = map[string][]string{}
				}
				o.Label[name] = append(o.Label[name], v.StringValue())
			case cg.AnyValueTagIntValue:
				if o.NumLabel == nil {
					o.NumLabel, o.NumUnit = map[string][]int64{}, map[string][]string{}
				}
				o.NumLabel[name] = append(o.NumLabel[name], v.IntValue())
				o.NumUnit[name] = append(o.NumUnit[name], dict.S(kv.UnitStrindex()))
			}
		}
		out.Sample = append(out.Sample, o)
	}
	return out
}
