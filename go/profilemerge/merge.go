// Package profilemerge folds a window of OTLP profiles into one (Dagr spec/53 §6): every
// function, location and stack once, the values of equal samples added up. What is equal is
// decided by the rules of github.com/google/pprof's profile.Merge, which is its gate.
package profilemerge

import (
	"encoding/binary"
	"slices"

	cb "otlpdagr/commonbridge"
	"otlpdagr/pprofbridge"
	"otlpgen/dagr"
	cg "otlpgen/otlpcommon"
	cd "otlpgen/otlpcommondirect"
	g "otlpgen/otlpprofiles"
	d "otlpgen/otlpprofilesdirect"
	r "otlpgen/otlpprofilesgraphrefs"
)

type mapping struct {
	start, limit, offset uint64
	file, build          int32
}
type mapKey struct {
	size, offset uint64
	id           int32 // build ID, else file
}
type function struct {
	name, system, file int32
	start              int64
}
type attr struct {
	key, unit, str int32
	num            int64
	isInt          bool
}
type line struct {
	fn        int32
	line, col int64
}
type location struct {
	mapping int32
	addr    uint64
	lines   []line
}
type sample struct {
	stack int32
	attrs []int32
	value int64
}

// table numbers distinct values from 1; 0 is the absent one.
type table[K comparable, V any] struct {
	at   map[K]int32
	vals []V
}

func newTable[K comparable, V any]() table[K, V] {
	return table[K, V]{at: map[K]int32{}, vals: make([]V, 1)}
}

func (t *table[K, V]) add(k K, v V) int32 {
	i := int32(len(t.vals))
	t.vals = append(t.vals, v)
	t.at[k] = i
	return i
}

// MaxDepth is the most functions a stack keeps: a profile may come from anywhere, and what reads
// a flame graph recurses. Go's own profiler stops far below it.
const MaxDepth = 1024

// Merger is a window being folded. Add profiles of ONE sample type; the zero value is not ready.
type Merger struct {
	strs    table[string, string]
	maps    table[mapKey, mapping]
	fns     table[function, function]
	attrs   table[attr, attr]
	locs    table[string, location]
	stacks  table[string, []int32]
	samples table[string, sample]

	typ, unit, ptyp, punit int32
	period                 int64
	start, end             uint64

	Profiles int
	Cut      int // stacks deeper than MaxDepth, which lost their outermost callers
	Skipped  int // attributes neither text nor integer, which pprof has no place for

	key  []byte
	idx  []int32
	mapI []int32
	fnI  []int32
	locI []int32
	stI  []int32
	atI  []int32
}

func New() *Merger {
	return &Merger{strs: newTable[string, string](), maps: newTable[mapKey, mapping](), fns: newTable[function, function](),
		attrs: newTable[attr, attr](), locs: newTable[string, location](), stacks: newTable[string, []int32](), samples: newTable[string, sample]()}
}

// Samples is how many distinct ones there are.
func (m *Merger) Samples() int { return len(m.samples.vals) - 1 }

func (m *Merger) s(v string) int32 {
	if v == "" {
		return 0
	}
	if i, ok := m.strs.at[v]; ok {
		return i
	}
	v = string(append([]byte(nil), v...)) // it borrows the record
	return m.strs.add(v, v)
}

// remap is a dictionary's table as merged numbers, all unknown yet: only what a sample reaches
// is merged, as in profile.Merge.
func remap(s []int32, n int) []int32 {
	s = append(s[:0], make([]int32, n)...)
	for i := range s {
		s[i] = -1
	}
	return s
}

// Add folds in one profile. An index that names nothing is an absent reference, so it is safe
// on any profile the readers accept.
func (m *Merger) Add(p g.ProfileAccessor, dict *pprofbridge.Dict) {
	m.mapI, m.fnI, m.locI = remap(m.mapI, len(dict.Mappings)), remap(m.fnI, len(dict.Functions)), remap(m.locI, len(dict.Locations))
	m.stI, m.atI = remap(m.stI, len(dict.Stacks)), remap(m.atI, len(dict.Attrs))
	if v, ok := p.SampleType(); ok {
		m.typ, m.unit = m.s(dict.S(v.TypeStrindex())), m.s(dict.S(v.UnitStrindex()))
	}
	if v, ok := p.PeriodType(); ok {
		m.ptyp, m.punit = m.s(dict.S(v.TypeStrindex())), m.s(dict.S(v.UnitStrindex()))
	}
	if v, _ := p.Period(); v > m.period {
		m.period = v
	}
	at, _ := p.TimeUnixNano()
	dur, _ := p.DurationNano()
	if m.Profiles == 0 || at < m.start {
		m.start = at
	}
	m.end = max(m.end, at+dur)
	m.Profiles++
	for it := p.SamplesIter(); ; {
		s, ok := it.Next()
		if !ok {
			break
		}
		var v int64
		for x := range s.ValuesAll() {
			v += x
		}
		if v == 0 {
			continue
		}
		si, _ := s.StackIndex()
		st := m.stack(si, dict)
		var few [8]int32
		as := few[:0]
		for k := range s.AttributeIndicesAll() {
			if a := m.attr(k, dict); a > 0 {
				as = append(as, a)
			}
		}
		slices.Sort(as)
		m.key = binary.AppendUvarint(m.key[:0], uint64(st))
		for _, a := range as {
			m.key = binary.AppendUvarint(m.key, uint64(a))
		}
		if i, ok := m.samples.at[string(m.key)]; ok {
			m.samples.vals[i].value += v
		} else {
			m.samples.add(string(m.key), sample{st, slices.Clone(as), v})
		}
	}
}

func (m *Merger) stack(i int32, dict *pprofbridge.Dict) int32 {
	a, ok := pprofbridge.At(dict.Stacks, i)
	if !ok {
		return 0
	}
	if m.stI[i] >= 0 {
		return m.stI[i]
	}
	m.idx = m.idx[:0]
	depth := 0
	for it := a.LocationIndicesIter(); ; {
		li, ok := it.Next()
		if !ok {
			break
		}
		if l := m.location(li, dict); l > 0 {
			if depth += max(1, len(m.locs.vals[l].lines)); depth > MaxDepth {
				m.Cut++
				break
			}
			m.idx = append(m.idx, l)
		}
	}
	m.key = m.key[:0]
	for _, l := range m.idx {
		m.key = binary.AppendUvarint(m.key, uint64(l))
	}
	n, ok := m.stacks.at[string(m.key)]
	if !ok {
		n = m.stacks.add(string(m.key), slices.Clone(m.idx))
	}
	m.stI[i] = n
	return n
}

func (m *Merger) location(i int32, dict *pprofbridge.Dict) int32 {
	a, ok := pprofbridge.At(dict.Locations, i)
	if !ok {
		return 0
	}
	if m.locI[i] >= 0 {
		return m.locI[i]
	}
	mi, _ := a.MappingIndex()
	l := location{mapping: m.mapping(mi, dict)}
	l.addr, _ = a.Address()
	rel := l.addr
	if src, ok := pprofbridge.At(dict.Mappings, mi); ok { // the same code at another address
		start, _ := src.MemoryStart()
		rel -= start
		l.addr = rel + m.maps.vals[l.mapping].start
	}
	m.key = binary.AppendUvarint(m.key[:0], uint64(l.mapping))
	m.key = binary.AppendUvarint(m.key, rel)
	for ln := range a.LinesAll() {
		fi, _ := ln.FunctionIndex()
		f := m.function(fi, dict)
		if f == 0 {
			continue
		}
		o := line{fn: f}
		o.line, _ = ln.Line()
		o.col, _ = ln.Column()
		l.lines = append(l.lines, o)
		m.key = binary.AppendUvarint(m.key, uint64(f))
		m.key = binary.AppendVarint(m.key, o.line)
		m.key = binary.AppendVarint(m.key, o.col)
	}
	n, ok := m.locs.at[string(m.key)]
	if !ok {
		n = m.locs.add(string(m.key), l)
	}
	m.locI[i] = n
	return n
}

func (m *Merger) mapping(i int32, dict *pprofbridge.Dict) int32 {
	a, ok := pprofbridge.At(dict.Mappings, i)
	if !ok {
		return 0
	}
	if m.mapI[i] >= 0 {
		return m.mapI[i]
	}
	o := mapping{file: m.s(dict.S(a.FilenameStrindex()))}
	o.start, _ = a.MemoryStart()
	o.limit, _ = a.MemoryLimit()
	o.offset, _ = a.FileOffset()
	for k := range a.AttributeIndicesAll() {
		if kv, ok := pprofbridge.At(dict.Attrs, k); ok && dict.S(kv.KeyStrindex()) == pprofbridge.BuildID {
			if v, ok := kv.Value(); ok && v.Tag() == cg.AnyValueTagStringValue {
				o.build = m.s(v.StringValue())
			}
		}
	}
	k := mapKey{size: (o.limit - o.start + 0xfff) &^ 0xfff, offset: o.offset, id: o.build}
	if k.id == 0 {
		k.id = o.file
	}
	n, ok := m.maps.at[k]
	if !ok {
		n = m.maps.add(k, o)
	}
	m.mapI[i] = n
	return n
}

func (m *Merger) function(i int32, dict *pprofbridge.Dict) int32 {
	a, ok := pprofbridge.At(dict.Functions, i)
	if !ok {
		return 0
	}
	if m.fnI[i] >= 0 {
		return m.fnI[i]
	}
	f := function{name: m.s(dict.S(a.NameStrindex())), system: m.s(dict.S(a.SystemNameStrindex())), file: m.s(dict.S(a.FilenameStrindex()))}
	f.start, _ = a.StartLine()
	n, ok := m.fns.at[f]
	if !ok {
		n = m.fns.add(f, f)
	}
	m.fnI[i] = n
	return n
}

func (m *Merger) attr(i int32, dict *pprofbridge.Dict) int32 {
	a, ok := pprofbridge.At(dict.Attrs, i)
	if !ok {
		return 0
	}
	if m.atI[i] >= 0 {
		return m.atI[i]
	}
	o := attr{key: m.s(dict.S(a.KeyStrindex())), unit: m.s(dict.S(a.UnitStrindex()))}
	n := int32(0)
	if v, ok := a.Value(); ok && (v.Tag() == cg.AnyValueTagStringValue || v.Tag() == cg.AnyValueTagIntValue) {
		if v.Tag() == cg.AnyValueTagIntValue {
			o.isInt, o.num = true, v.IntValue()
		} else {
			o.str = m.s(v.StringValue())
		}
		if n, ok = m.attrs.at[o]; !ok {
			n = m.attrs.add(o, o)
		}
	} else {
		m.Skipped++
	}
	m.atI[i] = n
	return n
}

func some[T comparable](v T) dagr.Opt[T] {
	var zero T
	return dagr.Opt[T]{V: v, Ok: v != zero}
}

// AppendGraph appends the window as an OtlpProfilesGraph: references where the other form has
// indices.
func (m *Merger) AppendGraph(dst []byte) []byte {
	w := r.NewOtlpProfilesGraphRefBuilder()
	strs := make([]dagr.Str, len(m.strs.vals))
	str := func(i int32) dagr.Str {
		if i > 0 && !strs[i].IsSet() {
			strs[i] = w.PutString(m.strs.vals[i])
		}
		return strs[i]
	}
	maps := make([]r.Mapping, len(m.maps.vals))
	for i, o := range m.maps.vals[1:] {
		f := r.MappingFields{MemoryStart: some(o.start), MemoryLimit: some(o.limit), FileOffset: some(o.offset), Filename: str(o.file)}
		if o.build > 0 {
			f.Attributes = []r.KeyValueAndUnit{w.PutKeyValueAndUnit(r.KeyValueAndUnitFields{Key: dagr.S(pprofbridge.BuildID),
				Value: dagr.Some(r.AnyValueStringValue(m.strs.vals[o.build]))})}
		}
		maps[i+1] = w.PutMapping(f)
	}
	fns := make([]r.Function, len(m.fns.vals))
	for i, o := range m.fns.vals[1:] {
		fns[i+1] = w.PutFunction(r.FunctionFields{Name: str(o.name), SystemName: str(o.system), Filename: str(o.file), StartLine: some(o.start)})
	}
	locs := make([]r.Location, len(m.locs.vals))
	var lines []r.Line
	for i, o := range m.locs.vals[1:] {
		lines = lines[:0]
		for _, l := range o.lines {
			lines = append(lines, w.PutLine(r.LineFields{Function: fns[l.fn], Line: some(l.line), Column: some(l.col)}))
		}
		f := r.LocationFields{Mapping: maps[o.mapping], Address: some(o.addr)}
		if len(lines) > 0 {
			f.Lines = lines
		}
		locs[i+1] = w.PutLocation(f)
	}
	stacks := make([]r.Stack, len(m.stacks.vals))
	var ls []r.Location
	for i, o := range m.stacks.vals[1:] {
		ls = ls[:0]
		for _, l := range o {
			ls = append(ls, locs[l])
		}
		stacks[i+1] = w.PutStack(r.StackFields{Locations: ls})
	}
	attrs := make([]r.KeyValueAndUnit, len(m.attrs.vals))
	for i, o := range m.attrs.vals[1:] {
		v := r.AnyValueStringValue(m.strs.vals[o.str])
		if o.isInt {
			v = r.AnyValueIntValue(o.num)
		}
		attrs[i+1] = w.PutKeyValueAndUnit(r.KeyValueAndUnitFields{Key: str(o.key), Unit: str(o.unit), Value: dagr.Some(v)})
	}
	samples := make([]r.Sample, 0, m.Samples())
	for _, o := range m.samples.vals[1:] {
		f := r.SampleFields{Stack: stacks[o.stack], Values: []int64{o.value}}
		for _, a := range o.attrs {
			f.Attributes = append(f.Attributes, attrs[a])
		}
		samples = append(samples, w.PutSample(f))
	}
	p := w.PutProfile(r.ProfileFields{SampleType: w.PutValueType(r.ValueTypeFields{Type: m.opt(m.typ), Unit: m.opt(m.unit)}),
		PeriodType: w.PutValueType(r.ValueTypeFields{Type: m.opt(m.ptyp), Unit: m.opt(m.punit)}), Period: some(m.period),
		TimeUnixNano: some(m.start), DurationNano: some(m.end - m.start), Samples: samples})
	return w.FinishAppend(dst, w.PutProfilesData(r.ProfilesDataFields{ResourceProfiles: []r.ResourceProfiles{
		w.PutResourceProfiles(r.ResourceProfilesFields{ScopeProfiles: []r.ScopeProfiles{w.PutScopeProfiles(r.ScopeProfilesFields{Profiles: []r.Profile{p}})}})}}))
}

func (m *Merger) opt(i int32) dagr.Opt[string] { return some(m.strs.vals[i]) }

// Value is the window as an ordinary OTLP profile with its dictionary.
func (m *Merger) Value() (d.Profile, d.ProfilesDictionary) {
	build := m.s(pprofbridge.BuildID) // before the string table is taken
	attrs := make([]d.KeyValueAndUnit, 1, len(m.attrs.vals))
	for _, o := range m.attrs.vals[1:] {
		v := cd.AnyValueStringValue(m.strs.vals[o.str])
		if o.isInt {
			v = cd.AnyValueIntValue(o.num)
		}
		attrs = append(attrs, d.KeyValueAndUnit{KeyStrindex: some(o.key), UnitStrindex: some(o.unit), Value: cb.Some(v)})
	}
	maps := make([]d.Mapping, 1, len(m.maps.vals))
	for _, o := range m.maps.vals[1:] {
		x := d.Mapping{MemoryStart: some(o.start), MemoryLimit: some(o.limit), FileOffset: some(o.offset), FilenameStrindex: some(o.file)}
		if o.build > 0 {
			x.AttributeIndices = cb.Some([]int32{int32(len(attrs))})
			attrs = append(attrs, d.KeyValueAndUnit{KeyStrindex: some(build), Value: cb.Some(cd.AnyValueStringValue(m.strs.vals[o.build]))})
		}
		maps = append(maps, x)
	}
	fns := make([]d.Function, 1, len(m.fns.vals))
	for _, o := range m.fns.vals[1:] {
		fns = append(fns, d.Function{NameStrindex: some(o.name), SystemNameStrindex: some(o.system), FilenameStrindex: some(o.file), StartLine: some(o.start)})
	}
	locs := make([]d.Location, 1, len(m.locs.vals))
	for _, o := range m.locs.vals[1:] {
		lines := make([]d.Line, len(o.lines))
		for i, l := range o.lines {
			lines[i] = d.Line{FunctionIndex: some(l.fn), Line: some(l.line), Column: some(l.col)}
		}
		locs = append(locs, d.Location{MappingIndex: some(o.mapping), Address: some(o.addr), Lines: cb.OptSlice(lines)})
	}
	stacks := make([]d.Stack, 1, len(m.stacks.vals))
	for _, o := range m.stacks.vals[1:] {
		stacks = append(stacks, d.Stack{LocationIndices: cb.OptSlice(o)})
	}
	samples := make([]d.Sample, 0, m.Samples())
	for _, o := range m.samples.vals[1:] {
		samples = append(samples, d.Sample{StackIndex: some(o.stack), AttributeIndices: cb.OptSlice(o.attrs), Values: cb.Some([]int64{o.value})})
	}
	return d.Profile{SampleType: cb.Some(d.ValueType{TypeStrindex: some(m.typ), UnitStrindex: some(m.unit)}),
			PeriodType: cb.Some(d.ValueType{TypeStrindex: some(m.ptyp), UnitStrindex: some(m.punit)}), Period: some(m.period),
			TimeUnixNano: some(m.start), DurationNano: some(m.end - m.start), Samples: cb.Some(samples)},
		d.ProfilesDictionary{StringTable: cb.Some(m.strs.vals), MappingTable: cb.Some(maps), FunctionTable: cb.Some(fns), LocationTable: cb.Some(locs),
			StackTable: cb.Some(stacks), LinkTable: cb.Some(make([]d.Link, 1)), AttributeTable: cb.Some(attrs)}
}

// AppendIndexed appends the window as an OtlpProfiles graph.
func (m *Merger) AppendIndexed(dst []byte) []byte {
	p, dict := m.Value()
	return d.NewOtlpProfilesBuilder().BuildAppend(dst, d.ProfilesData{Dictionary: cb.Some(dict),
		ResourceProfiles: cb.Some([]d.ResourceProfiles{{ScopeProfiles: cb.Some([]d.ScopeProfiles{{Profiles: cb.Some([]d.Profile{p})}})}})})
}
