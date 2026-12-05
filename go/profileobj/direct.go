package profileobj

import (
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pprofile"

	"otlpgen/dagr"
)

// Direct writes pdata STRAIGHT into the buffer, FlatBuffers-builder style: no arena and no
// object graph in between. It is the object serializer with every field read replaced by a
// read of the source, and "this node is written" kept as one offset per dictionary index.
// What a caller of such an API must get right by hand is all here: children before their
// parent, fields in reverse order, the offset of every shared node remembered. Same bytes
// as the arena (gate: TestSameBytesAsTheArena).
//
// Limits: a Slice / Map attribute value falls back to objects, and every out-of-range
// dictionary index is one empty node (the arena makes one per distinct index).
type Direct struct {
	b   *dagr.Builder
	dc  pprofile.ProfilesDictionary
	str pcommon.StringSlice

	// offsets of the dictionary's nodes, by index; 0 = not written yet
	fnOff, mapOff, locOff, stackOff, linkOff, attrOff []int

	vt     [15]dagr.VTableSite // one per node function
	strOff []int               // offsets of the string table's strings, by index
	iota   []int               // 0, 1, 2, …: the "elements" of every array, which the callbacks index with
	u64    []uint64
	i64    []int64
	kvK    []string
	kvV    []pcommon.Value

	// what the array callbacks below read; each is set right before its array is stored,
	// and no callback of one kind stores another array of the same kind
	rps      pprofile.ResourceProfilesSlice
	sps      pprofile.ScopeProfilesSlice
	profiles pprofile.ProfilesSlice
	samples  pprofile.SampleSlice
	lines    pprofile.LineSlice
	locIdx   pcommon.Int32Slice
	attrIdx  pcommon.Int32Slice

	fRP, fSP, fProfile, fSample, fLine, fLoc, fAttr, fKV func(*dagr.Builder, int) dagr.NodeStoreRef
}

func NewDirect() *Direct {
	d := &Direct{b: dagr.NewBuilder(0)}
	d.fRP, d.fSP, d.fProfile, d.fSample = d.resourceProfiles, d.scopeProfiles, d.profile, d.sample
	d.fLine, d.fLoc, d.fAttr, d.fKV = d.line, d.locationAt, d.attrAt, d.keyValue
	return d
}

func reset(s []int, n int) []int {
	if cap(s) < n {
		return make([]int, n)
	}
	s = s[:n]
	clear(s)
	return s
}

func (d *Direct) upTo(n int) []int {
	for len(d.iota) < n {
		d.iota = append(d.iota, len(d.iota))
	}
	return d.iota[:n]
}

// AppendTo encodes pd and appends the bytes to dst.
func (d *Direct) AppendTo(dst []byte, pd pprofile.Profiles) []byte {
	pass++
	b := d.b
	b.Reset()
	d.dc = pd.Dictionary()
	d.str = d.dc.StringTable()
	d.strOff = reset(d.strOff, d.str.Len())
	d.fnOff = reset(d.fnOff, d.dc.FunctionTable().Len())
	d.mapOff = reset(d.mapOff, d.dc.MappingTable().Len())
	d.locOff = reset(d.locOff, max(d.dc.LocationTable().Len(), 1))
	d.stackOff = reset(d.stackOff, d.dc.StackTable().Len())
	d.linkOff = reset(d.linkOff, d.dc.LinkTable().Len())
	d.attrOff = reset(d.attrOff, max(d.dc.AttributeTable().Len(), 1))

	off0 := -1
	if d.rps = pd.ResourceProfiles(); d.rps.Len() > 0 {
		off0 = b.StoreForwardPointer(dagr.StoreNodeRefArrayPlain(b, d.upTo(d.rps.Len()), d.fRP))
	}
	root := b.StoreVTableAt([]int{off0}, &d.vt[0])
	b.StoreLEB(uint64(b.Cursor()-root) << 2)
	return b.AppendTo(dst)
}

// utf8 stores string table entry i (which is s), or finds it by INDEX: no hashing of a
// string this encode has already written. The first store still goes through the builder's
// table by content, so the bytes are the ones a content lookup every time would give.
func (d *Direct) utf8(i int32, s string) int {
	if o := d.strOff[i]; o > 0 {
		return o
	}
	o := d.b.StoreUtf8(s, true)
	d.strOff[i] = o
	return o
}

func (d *Direct) s(i int32) string {
	if i <= 0 || int(i) >= d.str.Len() {
		return ""
	}
	return d.str.At(int(i))
}

func (d *Direct) resourceProfiles(b *dagr.Builder, i int) dagr.NodeStoreRef {
	rp := d.rps.At(i)
	var c2, c1 int
	url := rp.SchemaUrl()
	if url != "" {
		c2 = b.StoreUtf8(url, true)
	}
	sps := rp.ScopeProfiles()
	if sps.Len() > 0 {
		d.sps = sps
		c1 = dagr.StoreNodeRefArrayPlain(b, d.upTo(sps.Len()), d.fSP)
	}
	c0 := d.resource(rp.Resource())
	offs := [3]int{-1, -1, -1}
	if url != "" {
		offs[2] = b.StoreForwardPointer(c2)
	}
	if sps.Len() > 0 {
		offs[1] = b.StoreForwardPointer(c1)
	}
	offs[0] = b.StoreBidirectionalPointer(c0)
	return dagr.NodeStoreRef{Off: b.StoreVTableAt(offs[:], &d.vt[1])}
}

func (d *Direct) scopeProfiles(b *dagr.Builder, i int) dagr.NodeStoreRef {
	sp := d.sps.At(i)
	var c2, c1 int
	url := sp.SchemaUrl()
	if url != "" {
		c2 = b.StoreUtf8(url, true)
	}
	ps := sp.Profiles()
	if ps.Len() > 0 {
		d.profiles = ps
		c1 = dagr.StoreNodeRefArrayPlain(b, d.upTo(ps.Len()), d.fProfile)
	}
	c0 := d.scope(sp.Scope())
	offs := [3]int{-1, -1, -1}
	if url != "" {
		offs[2] = b.StoreForwardPointer(c2)
	}
	if ps.Len() > 0 {
		offs[1] = b.StoreForwardPointer(c1)
	}
	offs[0] = b.StoreBidirectionalPointer(c0)
	return dagr.NodeStoreRef{Off: b.StoreVTableAt(offs[:], &d.vt[2])}
}

func (d *Direct) keyValues(m pcommon.Map) (int, bool) {
	if m.Len() == 0 {
		return 0, false
	}
	d.kvK, d.kvV = d.kvK[:0], d.kvV[:0]
	for k, v := range m.All() {
		d.kvK, d.kvV = append(d.kvK, k), append(d.kvV, v)
	}
	return dagr.StoreNodeRefArrayPlain(d.b, d.upTo(len(d.kvK)), d.fKV), true
}

func (d *Direct) keyValue(b *dagr.Builder, i int) dagr.NodeStoreRef {
	k := d.kvK[i]
	c1, has1 := d.any(d.kvV[i]) // may reuse kvK / kvV only through the object fallback, which does not
	var c0 int
	if k != "" {
		c0 = b.StoreUtf8(k, true)
	}
	offs := [3]int{-1, -1, -1}
	if has1 {
		offs[1] = b.StoreUnionSlot(c1)
	}
	if k != "" {
		offs[0] = b.StoreForwardPointer(c0)
	}
	return dagr.NodeStoreRef{Off: b.StoreVTableAt(offs[:], &d.vt[3])}
}

func (d *Direct) any(v pcommon.Value) (dagr.UnionApplied, bool) {
	var u AnyValue
	switch v.Type() {
	case pcommon.ValueTypeStr:
		u = AnyValue{Kind: AnyString, Str: v.Str()}
	case pcommon.ValueTypeInt:
		u = AnyValue{Kind: AnyInt, Int: v.Int()}
	case pcommon.ValueTypeDouble:
		u = AnyValue{Kind: AnyDouble, F: v.Double()}
	case pcommon.ValueTypeBool:
		u = AnyValue{Kind: AnyBool, Bool: v.Bool()}
	case pcommon.ValueTypeEmpty:
		return dagr.UnionApplied{}, false
	default:
		u = (&encoder{}).value(v)
	}
	return applyAny(&u, d.b), true
}

func (d *Direct) resource(r pcommon.Resource) dagr.NodeStoreRef {
	b := d.b
	c0, has0 := d.keyValues(r.Attributes())
	offs := [3]int{-1, -1, -1}
	if n := r.DroppedAttributesCount(); n != 0 {
		offs[1] = b.StoreU32(n)
	}
	if has0 {
		offs[0] = b.StoreForwardPointer(c0)
	}
	return dagr.NodeStoreRef{Off: b.StoreVTableAt(offs[:], &d.vt[4])}
}

func (d *Direct) scope(s pcommon.InstrumentationScope) dagr.NodeStoreRef {
	b := d.b
	c2, has2 := d.keyValues(s.Attributes())
	var c1, c0 int
	ver, name := s.Version(), s.Name()
	if ver != "" {
		c1 = b.StoreUtf8(ver, true)
	}
	if name != "" {
		c0 = b.StoreUtf8(name, true)
	}
	offs := [4]int{-1, -1, -1, -1}
	if n := s.DroppedAttributesCount(); n != 0 {
		offs[3] = b.StoreU32(n)
	}
	if has2 {
		offs[2] = b.StoreForwardPointer(c2)
	}
	if ver != "" {
		offs[1] = b.StoreForwardPointer(c1)
	}
	if name != "" {
		offs[0] = b.StoreForwardPointer(c0)
	}
	return dagr.NodeStoreRef{Off: b.StoreVTableAt(offs[:], &d.vt[5])}
}

func (d *Direct) valueType(v pprofile.ValueType) (dagr.NodeStoreRef, bool) {
	if v.TypeStrindex() == 0 && v.UnitStrindex() == 0 {
		return dagr.NodeStoreRef{}, false
	}
	b := d.b
	before := b.Cursor()
	if u := d.s(v.UnitStrindex()); u != "" {
		b.StoreUtf8Tagged(u, 3)
	}
	if t := d.s(v.TypeStrindex()); t != "" {
		b.StoreUtf8Tagged(t, 1)
	}
	b.StoreLEB(uint64(b.Cursor() - before))
	return dagr.NodeStoreRef{Off: b.Cursor()}, true
}

func (d *Direct) attrs(idx pcommon.Int32Slice) (int, bool) {
	if idx.Len() == 0 {
		return 0, false
	}
	d.attrIdx = idx
	return dagr.StoreNodeRefArrayPlain(d.b, d.upTo(idx.Len()), d.fAttr), true
}

func (d *Direct) profile(b *dagr.Builder, i int) dagr.NodeStoreRef {
	p := d.profiles.At(i)
	var c9, c8, c6, c1 int
	c10, has10 := d.attrs(p.AttributeIndices())
	payload := p.OriginalPayload()
	if payload.Len() > 0 {
		c9 = b.StoreData(payload.AsRaw())
	}
	format := p.OriginalPayloadFormat()
	if format != "" {
		c8 = b.StoreUtf8(format, true)
	}
	id := p.ProfileID()
	if !id.IsEmpty() {
		c6 = b.StoreData(id[:])
	}
	c4, has4 := d.valueType(p.PeriodType())
	ss := p.Samples()
	if ss.Len() > 0 {
		d.samples = ss
		c1 = dagr.StoreNodeRefArrayPlain(b, d.upTo(ss.Len()), d.fSample)
	}
	c0, has0 := d.valueType(p.SampleType())
	offs := [11]int{-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1}
	if has10 {
		offs[10] = b.StoreForwardPointer(c10)
	}
	if payload.Len() > 0 {
		offs[9] = b.StoreForwardPointer(c9)
	}
	if format != "" {
		offs[8] = b.StoreForwardPointer(c8)
	}
	if n := p.DroppedAttributesCount(); n != 0 {
		offs[7] = b.StoreU32(n)
	}
	if !id.IsEmpty() {
		offs[6] = b.StoreForwardPointer(c6)
	}
	if v := p.Period(); v != 0 {
		offs[5] = b.StoreI64(v)
	}
	if has4 {
		offs[4] = b.StoreBidirectionalPointer(c4)
	}
	if v := p.DurationNano(); v != 0 {
		offs[3] = b.StoreU64(v)
	}
	if v := uint64(p.Time()); v != 0 {
		offs[2] = b.StoreU64(v)
	}
	if ss.Len() > 0 {
		offs[1] = b.StoreForwardPointer(c1)
	}
	if has0 {
		offs[0] = b.StoreBidirectionalPointer(c0)
	}
	return dagr.NodeStoreRef{Off: b.StoreVTableAt(offs[:], &d.vt[6])}
}

func (d *Direct) sample(b *dagr.Builder, i int) dagr.NodeStoreRef {
	s := d.samples.At(i)
	var c4, c3 int
	ts, vs := s.TimestampsUnixNano(), s.Values()
	if ts.Len() > 0 {
		d.u64 = d.u64[:0]
		for j := 0; j < ts.Len(); j++ {
			d.u64 = append(d.u64, ts.At(j))
		}
		c4 = dagr.StoreFixedLE(b, d.u64)
	}
	if vs.Len() > 0 {
		d.i64 = d.i64[:0]
		for j := 0; j < vs.Len(); j++ {
			d.i64 = append(d.i64, vs.At(j))
		}
		c3 = dagr.StoreFixedLE(b, d.i64)
	}
	c2 := d.link(s.LinkIndex())
	c1, has1 := d.attrs(s.AttributeIndices())
	c0 := d.stack(s.StackIndex())
	offs := [5]int{-1, -1, -1, -1, -1}
	if ts.Len() > 0 {
		offs[4] = b.StoreForwardPointer(c4)
	}
	if vs.Len() > 0 {
		offs[3] = b.StoreForwardPointer(c3)
	}
	if c2 > 0 {
		offs[2] = b.StoreBidirectionalPointer(dagr.NodeStoreRef{Off: c2})
	}
	if has1 {
		offs[1] = b.StoreForwardPointer(c1)
	}
	if c0 > 0 {
		offs[0] = b.StoreBidirectionalPointer(dagr.NodeStoreRef{Off: c0})
	}
	return dagr.NodeStoreRef{Off: b.StoreVTableAt(offs[:], &d.vt[7])}
}

// The dictionary's nodes: each returns the node's offset, 0 for "no such node".

func (d *Direct) stack(i int32) int {
	if i <= 0 || int(i) >= len(d.stackOff) {
		return 0
	}
	if o := d.stackOff[i]; o > 0 {
		return o
	}
	b := d.b
	off0 := -1
	if li := d.dc.StackTable().At(int(i)).LocationIndices(); li.Len() > 0 {
		d.locIdx = li
		off0 = b.StoreForwardPointer(dagr.StoreNodeRefArrayPlain(b, d.upTo(li.Len()), d.fLoc))
	}
	o := b.StoreVTableAt([]int{off0}, &d.vt[8])
	d.stackOff[i] = o
	return o
}

func (d *Direct) locationAt(b *dagr.Builder, j int) dagr.NodeStoreRef {
	i := d.locIdx.At(j)
	if i <= 0 || int(i) >= d.dc.LocationTable().Len() {
		i = 0
	}
	if o := d.locOff[i]; o > 0 {
		return dagr.NodeStoreRef{Off: o}
	}
	offs := [4]int{-1, -1, -1, -1}
	if i > 0 {
		l := d.dc.LocationTable().At(int(i))
		var c2 int
		c3, has3 := d.attrs(l.AttributeIndices())
		ls := l.Lines()
		if ls.Len() > 0 {
			d.lines = ls
			c2 = dagr.StoreNodeRefArrayPlain(b, d.upTo(ls.Len()), d.fLine)
		}
		c0 := d.mapping(l.MappingIndex())
		if has3 {
			offs[3] = b.StoreForwardPointer(c3)
		}
		if ls.Len() > 0 {
			offs[2] = b.StoreForwardPointer(c2)
		}
		if a := l.Address(); a != 0 {
			offs[1] = b.StoreU64(a)
		}
		if c0 > 0 {
			offs[0] = b.StoreBidirectionalPointer(dagr.NodeStoreRef{Off: c0})
		}
	}
	o := b.StoreVTableAt(offs[:], &d.vt[9])
	d.locOff[i] = o
	return dagr.NodeStoreRef{Off: o}
}

func (d *Direct) line(b *dagr.Builder, j int) dagr.NodeStoreRef {
	ln := d.lines.At(j)
	c0 := d.function(ln.FunctionIndex())
	offs := [3]int{-1, -1, -1}
	if v := ln.Column(); v != 0 {
		offs[2] = b.StoreI64(v)
	}
	if v := ln.Line(); v != 0 {
		offs[1] = b.StoreI64(v)
	}
	if c0 > 0 {
		offs[0] = b.StoreBidirectionalPointer(dagr.NodeStoreRef{Off: c0})
	}
	return dagr.NodeStoreRef{Off: b.StoreVTableAt(offs[:], &d.vt[10])}
}

func (d *Direct) function(i int32) int {
	if i <= 0 || int(i) >= len(d.fnOff) {
		return 0
	}
	if o := d.fnOff[i]; o > 0 {
		return o
	}
	b := d.b
	f := d.dc.FunctionTable().At(int(i))
	file, sys, name := d.s(f.FilenameStrindex()), d.s(f.SystemNameStrindex()), d.s(f.NameStrindex())
	var c2, c1, c0 int
	if file != "" {
		c2 = d.utf8(f.FilenameStrindex(), file)
	}
	if sys != "" {
		c1 = d.utf8(f.SystemNameStrindex(), sys)
	}
	if name != "" {
		c0 = d.utf8(f.NameStrindex(), name)
	}
	offs := [4]int{-1, -1, -1, -1}
	if v := f.StartLine(); v != 0 {
		offs[3] = b.StoreI64(v)
	}
	if file != "" {
		offs[2] = b.StoreForwardPointer(c2)
	}
	if sys != "" {
		offs[1] = b.StoreForwardPointer(c1)
	}
	if name != "" {
		offs[0] = b.StoreForwardPointer(c0)
	}
	o := b.StoreVTableAt(offs[:], &d.vt[11])
	d.fnOff[i] = o
	return o
}

func (d *Direct) mapping(i int32) int {
	if i <= 0 || int(i) >= len(d.mapOff) {
		return 0
	}
	if o := d.mapOff[i]; o > 0 {
		return o
	}
	b := d.b
	m := d.dc.MappingTable().At(int(i))
	var c3 int
	c4, has4 := d.attrs(m.AttributeIndices())
	file := d.s(m.FilenameStrindex())
	if file != "" {
		c3 = d.utf8(m.FilenameStrindex(), file)
	}
	offs := [5]int{-1, -1, -1, -1, -1}
	if has4 {
		offs[4] = b.StoreForwardPointer(c4)
	}
	if file != "" {
		offs[3] = b.StoreForwardPointer(c3)
	}
	if v := m.FileOffset(); v != 0 {
		offs[2] = b.StoreU64(v)
	}
	if v := m.MemoryLimit(); v != 0 {
		offs[1] = b.StoreU64(v)
	}
	if v := m.MemoryStart(); v != 0 {
		offs[0] = b.StoreU64(v)
	}
	o := b.StoreVTableAt(offs[:], &d.vt[12])
	d.mapOff[i] = o
	return o
}

func (d *Direct) link(i int32) int {
	if i <= 0 || int(i) >= len(d.linkOff) {
		return 0
	}
	if o := d.linkOff[i]; o > 0 {
		return o
	}
	b := d.b
	l := d.dc.LinkTable().At(int(i))
	tid, sid := l.TraceID(), l.SpanID()
	var c1, c0 int
	if !sid.IsEmpty() {
		c1 = b.StoreData(sid[:])
	}
	if !tid.IsEmpty() {
		c0 = b.StoreData(tid[:])
	}
	offs := [2]int{-1, -1}
	if !sid.IsEmpty() {
		offs[1] = b.StoreForwardPointer(c1)
	}
	if !tid.IsEmpty() {
		offs[0] = b.StoreForwardPointer(c0)
	}
	o := b.StoreVTableAt(offs[:], &d.vt[13])
	d.linkOff[i] = o
	return o
}

func (d *Direct) attrAt(b *dagr.Builder, j int) dagr.NodeStoreRef {
	i := d.attrIdx.At(j)
	if i <= 0 || int(i) >= d.dc.AttributeTable().Len() {
		i = 0
	}
	if o := d.attrOff[i]; o > 0 {
		return dagr.NodeStoreRef{Off: o}
	}
	offs := [3]int{-1, -1, -1}
	if i > 0 {
		kv := d.dc.AttributeTable().At(int(i))
		unit, key := d.s(kv.UnitStrindex()), d.s(kv.KeyStrindex())
		var c2, c0 int
		if unit != "" {
			c2 = d.utf8(kv.UnitStrindex(), unit)
		}
		c1, has1 := d.any(kv.Value())
		if key != "" {
			c0 = d.utf8(kv.KeyStrindex(), key)
		}
		if unit != "" {
			offs[2] = b.StoreForwardPointer(c2)
		}
		if has1 {
			offs[1] = b.StoreUnionSlot(c1)
		}
		if key != "" {
			offs[0] = b.StoreForwardPointer(c0)
		}
	}
	o := b.StoreVTableAt(offs[:], &d.vt[14])
	d.attrOff[i] = o
	return dagr.NodeStoreRef{Off: o}
}
