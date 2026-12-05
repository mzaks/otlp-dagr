package profileobj

import "otlpgen/dagr"

// The serializer is a line-for-line port of the generated arena serializer
// (otlpgen/otlpprofilesgraph, `store{Node}`), with the arena's handle reads replaced by
// field reads and the builder's node cache (BeginStoring / FinishStoring: two map
// operations per node) by the node's own `off`. Same stores in the same order, so the
// bytes are the arena's.

// A node's `off` is `pass<<40 | offset`: the offset counts only for the pass that wrote
// it, so a graph can be serialized again without being walked to clear it. Offset 0 is
// "being written". (`pass` is a package variable: one serialization at a time, which is
// enough for a prototype; a generated version would keep it in the builder.)
var pass int

const offMask = 1<<40 - 1

func begin(off *int) (dagr.NodeStoreRef, bool) {
	if *off>>40 == pass {
		if *off&offMask == 0 {
			panic("profileobj: a cycle (this prototype does not late-bind)")
		}
		return dagr.NodeStoreRef{Off: *off & offMask}, true
	}
	*off = pass << 40
	return dagr.NodeStoreRef{}, false
}

func done(off *int, o int) dagr.NodeStoreRef {
	*off = pass<<40 | o
	return dagr.NodeStoreRef{Off: o}
}

func applyAny(u *AnyValue, b *dagr.Builder) dagr.UnionApplied {
	switch u.Kind {
	case AnyString:
		o := b.StoreUtf8(u.Str, true)
		return dagr.UnionApplied{ID: 0, Emit: func(b *dagr.Builder) { b.StoreForwardPointer(o) }}
	case AnyBool:
		v := u.Bool
		return dagr.UnionApplied{ID: 1, Emit: func(b *dagr.Builder) { b.StoreBool(v) }}
	case AnyInt:
		v := u.Int
		return dagr.UnionApplied{ID: 2, Emit: func(b *dagr.Builder) { b.StoreI64(v) }}
	case AnyDouble:
		v := u.F
		return dagr.UnionApplied{ID: 3, Emit: func(b *dagr.Builder) { b.StoreF64(v) }}
	case AnyArray:
		o := storeAnyArr(u.Arr, b)
		return dagr.UnionApplied{ID: 4, Emit: func(b *dagr.Builder) { b.StoreForwardPointer(o) }}
	case AnyKvlist:
		o := dagr.StoreNodeRefArrayPlain(b, u.Kv, storeKeyValue)
		return dagr.UnionApplied{ID: 5, Emit: func(b *dagr.Builder) { b.StoreForwardPointer(o) }}
	case AnyBytes:
		o := b.StoreData(u.Bytes)
		return dagr.UnionApplied{ID: 6, Emit: func(b *dagr.Builder) { b.StoreForwardPointer(o) }}
	case AnyStrindex:
		v := int32(u.Int)
		return dagr.UnionApplied{ID: 7, Emit: func(b *dagr.Builder) { b.StoreI32(v) }}
	}
	panic("profileobj: AnyValue without a variant")
}

func anyElem(u *AnyValue, b *dagr.Builder) dagr.UnionArrElem {
	switch u.Kind {
	case AnyString:
		return dagr.UnionArrElem{Kind: 'p', Val: uint64(b.StoreUtf8(u.Str, true)), Tid: 0}
	case AnyBool:
		return dagr.UnionArrElem{Kind: 'v', Val: dagr.BoolBit(u.Bool), Tid: 1}
	case AnyInt:
		return dagr.UnionArrElem{Kind: 'v', Val: uint64(u.Int), Tid: 2}
	case AnyDouble:
		return dagr.UnionArrElem{Kind: 'v', Val: dagr.F64Bits(u.F), Tid: 3}
	case AnyArray:
		return dagr.UnionArrElem{Kind: 'p', Val: uint64(storeAnyArr(u.Arr, b)), Tid: 4}
	case AnyKvlist:
		return dagr.UnionArrElem{Kind: 'p', Val: uint64(dagr.StoreNodeRefArrayPlain(b, u.Kv, storeKeyValue)), Tid: 5}
	case AnyBytes:
		return dagr.UnionArrElem{Kind: 'p', Val: uint64(b.StoreData(u.Bytes)), Tid: 6}
	case AnyStrindex:
		return dagr.UnionArrElem{Kind: 'v', Val: uint64(uint32(u.Int)), Tid: 7}
	}
	panic("profileobj: AnyValue without a variant")
}

func storeAnyArr(l []AnyValue, b *dagr.Builder) int {
	applied := make([]dagr.Opt[dagr.UnionArrElem], 0, len(l))
	for i := len(l) - 1; i >= 0; i-- {
		if l[i].Kind == AnyNone {
			applied = append(applied, dagr.None[dagr.UnionArrElem]())
			continue
		}
		applied = append(applied, dagr.Some(anyElem(&l[i], b)))
	}
	return b.StoreUnionArray(len(l), applied, 4, true)
}

func utf8(b *dagr.Builder, s string) int { return b.StoreUtf8(s, true) }

func storeKeyValue(b *dagr.Builder, n *KeyValue) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	var c1 dagr.UnionApplied
	has1 := n.Value.Kind != AnyNone
	if has1 {
		c1 = applyAny(&n.Value, b)
	}
	var c0 int
	if n.Key != "" {
		c0 = b.StoreUtf8(n.Key, true)
	}
	off2 := -1
	if n.KeyStrindex != 0 {
		off2 = b.StoreI32(n.KeyStrindex)
	}
	off1 := -1
	if has1 {
		off1 = b.StoreUnionSlot(c1)
	}
	off0 := -1
	if n.Key != "" {
		off0 = b.StoreForwardPointer(c0)
	}
	return done(&n.off, b.StoreVTable([]int{off0, off1, off2}))
}

func storeScope(b *dagr.Builder, n *InstrumentationScope) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	var c2, c1, c0 int
	if len(n.Attributes) > 0 {
		c2 = dagr.StoreNodeRefArrayPlain(b, n.Attributes, storeKeyValue)
	}
	if n.Version != "" {
		c1 = b.StoreUtf8(n.Version, true)
	}
	if n.Name != "" {
		c0 = b.StoreUtf8(n.Name, true)
	}
	off3, off2, off1, off0 := -1, -1, -1, -1
	if n.DroppedAttributesCount != 0 {
		off3 = b.StoreU32(n.DroppedAttributesCount)
	}
	if len(n.Attributes) > 0 {
		off2 = b.StoreForwardPointer(c2)
	}
	if n.Version != "" {
		off1 = b.StoreForwardPointer(c1)
	}
	if n.Name != "" {
		off0 = b.StoreForwardPointer(c0)
	}
	return done(&n.off, b.StoreVTable([]int{off0, off1, off2, off3}))
}

func storeEntityRef(b *dagr.Builder, n *EntityRef) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	var c3, c2, c1, c0 int
	if len(n.DescriptionKeys) > 0 {
		c3 = dagr.StorePtrTableArrayPlain(b, n.DescriptionKeys, utf8)
	}
	if len(n.IDKeys) > 0 {
		c2 = dagr.StorePtrTableArrayPlain(b, n.IDKeys, utf8)
	}
	if n.Type != "" {
		c1 = b.StoreUtf8(n.Type, true)
	}
	if n.SchemaURL != "" {
		c0 = b.StoreUtf8(n.SchemaURL, true)
	}
	off3, off2, off1, off0 := -1, -1, -1, -1
	if len(n.DescriptionKeys) > 0 {
		off3 = b.StoreForwardPointer(c3)
	}
	if len(n.IDKeys) > 0 {
		off2 = b.StoreForwardPointer(c2)
	}
	if n.Type != "" {
		off1 = b.StoreForwardPointer(c1)
	}
	if n.SchemaURL != "" {
		off0 = b.StoreForwardPointer(c0)
	}
	return done(&n.off, b.StoreVTable([]int{off0, off1, off2, off3}))
}

func storeResource(b *dagr.Builder, n *Resource) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	var c2, c0 int
	if len(n.EntityRefs) > 0 {
		c2 = dagr.StoreNodeRefArrayPlain(b, n.EntityRefs, storeEntityRef)
	}
	if len(n.Attributes) > 0 {
		c0 = dagr.StoreNodeRefArrayPlain(b, n.Attributes, storeKeyValue)
	}
	off2, off1, off0 := -1, -1, -1
	if len(n.EntityRefs) > 0 {
		off2 = b.StoreForwardPointer(c2)
	}
	if n.DroppedAttributesCount != 0 {
		off1 = b.StoreU32(n.DroppedAttributesCount)
	}
	if len(n.Attributes) > 0 {
		off0 = b.StoreForwardPointer(c0)
	}
	return done(&n.off, b.StoreVTable([]int{off0, off1, off2}))
}

func storeProfilesData(b *dagr.Builder, n *ProfilesData) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	off0 := -1
	if len(n.ResourceProfiles) > 0 {
		off0 = b.StoreForwardPointer(dagr.StoreNodeRefArrayPlain(b, n.ResourceProfiles, storeResourceProfiles))
	}
	return done(&n.off, b.StoreVTable([]int{off0}))
}

func storeResourceProfiles(b *dagr.Builder, n *ResourceProfiles) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	var c2, c1 int
	var c0 dagr.NodeStoreRef
	if n.SchemaURL != "" {
		c2 = b.StoreUtf8(n.SchemaURL, true)
	}
	if len(n.ScopeProfiles) > 0 {
		c1 = dagr.StoreNodeRefArrayPlain(b, n.ScopeProfiles, storeScopeProfiles)
	}
	if n.Resource != nil {
		c0 = storeResource(b, n.Resource)
	}
	off2, off1, off0 := -1, -1, -1
	if n.SchemaURL != "" {
		off2 = b.StoreForwardPointer(c2)
	}
	if len(n.ScopeProfiles) > 0 {
		off1 = b.StoreForwardPointer(c1)
	}
	if n.Resource != nil {
		off0 = b.StoreBidirectionalPointer(c0)
	}
	return done(&n.off, b.StoreVTable([]int{off0, off1, off2}))
}

func storeScopeProfiles(b *dagr.Builder, n *ScopeProfiles) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	var c2, c1 int
	var c0 dagr.NodeStoreRef
	if n.SchemaURL != "" {
		c2 = b.StoreUtf8(n.SchemaURL, true)
	}
	if len(n.Profiles) > 0 {
		c1 = dagr.StoreNodeRefArrayPlain(b, n.Profiles, storeProfile)
	}
	if n.Scope != nil {
		c0 = storeScope(b, n.Scope)
	}
	off2, off1, off0 := -1, -1, -1
	if n.SchemaURL != "" {
		off2 = b.StoreForwardPointer(c2)
	}
	if len(n.Profiles) > 0 {
		off1 = b.StoreForwardPointer(c1)
	}
	if n.Scope != nil {
		off0 = b.StoreBidirectionalPointer(c0)
	}
	return done(&n.off, b.StoreVTable([]int{off0, off1, off2}))
}

// ValueType is a PACKED node: stored inline in the buffer, shared by pointer.
func storeValueType(b *dagr.Builder, n *ValueType) dagr.NodeStoreRef {
	if n.off>>40 == pass {
		return dagr.NodeStoreRef{Off: n.off & offMask}
	}
	before := b.Cursor()
	if n.Unit != "" {
		b.StoreUtf8Tagged(n.Unit, 3)
	}
	if n.Type != "" {
		b.StoreUtf8Tagged(n.Type, 1)
	}
	b.StoreLEB(uint64(b.Cursor() - before))
	return done(&n.off, b.Cursor())
}

func storeProfile(b *dagr.Builder, n *Profile) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	var c10, c9, c8, c6, c1 int
	var c4, c0 dagr.NodeStoreRef
	if len(n.Attributes) > 0 {
		c10 = dagr.StoreNodeRefArrayPlain(b, n.Attributes, storeKeyValueAndUnit)
	}
	if len(n.OriginalPayload) > 0 {
		c9 = b.StoreData(n.OriginalPayload)
	}
	if n.OriginalPayloadFormat != "" {
		c8 = b.StoreUtf8(n.OriginalPayloadFormat, true)
	}
	if len(n.ProfileID) > 0 {
		c6 = b.StoreData(n.ProfileID)
	}
	if n.PeriodType != nil {
		c4 = storeValueType(b, n.PeriodType)
	}
	if len(n.Samples) > 0 {
		c1 = dagr.StoreNodeRefArrayPlain(b, n.Samples, storeSample)
	}
	if n.SampleType != nil {
		c0 = storeValueType(b, n.SampleType)
	}
	offs := [11]int{-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1}
	if len(n.Attributes) > 0 {
		offs[10] = b.StoreForwardPointer(c10)
	}
	if len(n.OriginalPayload) > 0 {
		offs[9] = b.StoreForwardPointer(c9)
	}
	if n.OriginalPayloadFormat != "" {
		offs[8] = b.StoreForwardPointer(c8)
	}
	if n.DroppedAttributesCount != 0 {
		offs[7] = b.StoreU32(n.DroppedAttributesCount)
	}
	if len(n.ProfileID) > 0 {
		offs[6] = b.StoreForwardPointer(c6)
	}
	if n.Period != 0 {
		offs[5] = b.StoreI64(n.Period)
	}
	if n.PeriodType != nil {
		offs[4] = b.StoreBidirectionalPointer(c4)
	}
	if n.DurationNano != 0 {
		offs[3] = b.StoreU64(n.DurationNano)
	}
	if n.TimeUnixNano != 0 {
		offs[2] = b.StoreU64(n.TimeUnixNano)
	}
	if len(n.Samples) > 0 {
		offs[1] = b.StoreForwardPointer(c1)
	}
	if n.SampleType != nil {
		offs[0] = b.StoreBidirectionalPointer(c0)
	}
	return done(&n.off, b.StoreVTable(offs[:]))
}

func storeSample(b *dagr.Builder, n *Sample) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	var c4, c3, c1 int
	var c2, c0 dagr.NodeStoreRef
	if len(n.TimestampsUnixNano) > 0 {
		c4 = dagr.StoreFixedArray(b, n.TimestampsUnixNano, dagr.StU64)
	}
	if len(n.Values) > 0 {
		c3 = dagr.StoreFixedArray(b, n.Values, dagr.StI64)
	}
	if n.Link != nil {
		c2 = storeLink(b, n.Link)
	}
	if len(n.Attributes) > 0 {
		c1 = dagr.StoreNodeRefArrayPlain(b, n.Attributes, storeKeyValueAndUnit)
	}
	if n.Stack != nil {
		c0 = storeStack(b, n.Stack)
	}
	offs := [5]int{-1, -1, -1, -1, -1}
	if len(n.TimestampsUnixNano) > 0 {
		offs[4] = b.StoreForwardPointer(c4)
	}
	if len(n.Values) > 0 {
		offs[3] = b.StoreForwardPointer(c3)
	}
	if n.Link != nil {
		offs[2] = b.StoreBidirectionalPointer(c2)
	}
	if len(n.Attributes) > 0 {
		offs[1] = b.StoreForwardPointer(c1)
	}
	if n.Stack != nil {
		offs[0] = b.StoreBidirectionalPointer(c0)
	}
	return done(&n.off, b.StoreVTable(offs[:]))
}

func storeStack(b *dagr.Builder, n *Stack) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	off0 := -1
	if len(n.Locations) > 0 {
		off0 = b.StoreForwardPointer(dagr.StoreNodeRefArrayPlain(b, n.Locations, storeLocation))
	}
	return done(&n.off, b.StoreVTable([]int{off0}))
}

func storeLocation(b *dagr.Builder, n *Location) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	var c3, c2 int
	var c0 dagr.NodeStoreRef
	if len(n.Attributes) > 0 {
		c3 = dagr.StoreNodeRefArrayPlain(b, n.Attributes, storeKeyValueAndUnit)
	}
	if len(n.Lines) > 0 {
		c2 = dagr.StoreNodeRefArrayPlain(b, n.Lines, storeLine)
	}
	if n.Mapping != nil {
		c0 = storeMapping(b, n.Mapping)
	}
	offs := [4]int{-1, -1, -1, -1}
	if len(n.Attributes) > 0 {
		offs[3] = b.StoreForwardPointer(c3)
	}
	if len(n.Lines) > 0 {
		offs[2] = b.StoreForwardPointer(c2)
	}
	if n.Address != 0 {
		offs[1] = b.StoreU64(n.Address)
	}
	if n.Mapping != nil {
		offs[0] = b.StoreBidirectionalPointer(c0)
	}
	return done(&n.off, b.StoreVTable(offs[:]))
}

func storeLine(b *dagr.Builder, n *Line) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	var c0 dagr.NodeStoreRef
	if n.Function != nil {
		c0 = storeFunction(b, n.Function)
	}
	offs := [3]int{-1, -1, -1}
	if n.Column != 0 {
		offs[2] = b.StoreI64(n.Column)
	}
	if n.Line != 0 {
		offs[1] = b.StoreI64(n.Line)
	}
	if n.Function != nil {
		offs[0] = b.StoreBidirectionalPointer(c0)
	}
	return done(&n.off, b.StoreVTable(offs[:]))
}

func storeFunction(b *dagr.Builder, n *Function) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	var c2, c1, c0 int
	if n.Filename != "" {
		c2 = b.StoreUtf8(n.Filename, true)
	}
	if n.SystemName != "" {
		c1 = b.StoreUtf8(n.SystemName, true)
	}
	if n.Name != "" {
		c0 = b.StoreUtf8(n.Name, true)
	}
	offs := [4]int{-1, -1, -1, -1}
	if n.StartLine != 0 {
		offs[3] = b.StoreI64(n.StartLine)
	}
	if n.Filename != "" {
		offs[2] = b.StoreForwardPointer(c2)
	}
	if n.SystemName != "" {
		offs[1] = b.StoreForwardPointer(c1)
	}
	if n.Name != "" {
		offs[0] = b.StoreForwardPointer(c0)
	}
	return done(&n.off, b.StoreVTable(offs[:]))
}

func storeMapping(b *dagr.Builder, n *Mapping) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	var c4, c3 int
	if len(n.Attributes) > 0 {
		c4 = dagr.StoreNodeRefArrayPlain(b, n.Attributes, storeKeyValueAndUnit)
	}
	if n.Filename != "" {
		c3 = b.StoreUtf8(n.Filename, true)
	}
	offs := [5]int{-1, -1, -1, -1, -1}
	if len(n.Attributes) > 0 {
		offs[4] = b.StoreForwardPointer(c4)
	}
	if n.Filename != "" {
		offs[3] = b.StoreForwardPointer(c3)
	}
	if n.FileOffset != 0 {
		offs[2] = b.StoreU64(n.FileOffset)
	}
	if n.MemoryLimit != 0 {
		offs[1] = b.StoreU64(n.MemoryLimit)
	}
	if n.MemoryStart != 0 {
		offs[0] = b.StoreU64(n.MemoryStart)
	}
	return done(&n.off, b.StoreVTable(offs[:]))
}

func storeLink(b *dagr.Builder, n *Link) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	var c1, c0 int
	if len(n.SpanID) > 0 {
		c1 = b.StoreData(n.SpanID)
	}
	if len(n.TraceID) > 0 {
		c0 = b.StoreData(n.TraceID)
	}
	offs := [2]int{-1, -1}
	if len(n.SpanID) > 0 {
		offs[1] = b.StoreForwardPointer(c1)
	}
	if len(n.TraceID) > 0 {
		offs[0] = b.StoreForwardPointer(c0)
	}
	return done(&n.off, b.StoreVTable(offs[:]))
}

func storeKeyValueAndUnit(b *dagr.Builder, n *KeyValueAndUnit) dagr.NodeStoreRef {
	if r, ok := begin(&n.off); ok {
		return r
	}
	var c2, c0 int
	var c1 dagr.UnionApplied
	has1 := n.Value.Kind != AnyNone
	if n.Unit != "" {
		c2 = b.StoreUtf8(n.Unit, true)
	}
	if has1 {
		c1 = applyAny(&n.Value, b)
	}
	if n.Key != "" {
		c0 = b.StoreUtf8(n.Key, true)
	}
	offs := [3]int{-1, -1, -1}
	if n.Unit != "" {
		offs[2] = b.StoreForwardPointer(c2)
	}
	if has1 {
		offs[1] = b.StoreUnionSlot(c1)
	}
	if n.Key != "" {
		offs[0] = b.StoreForwardPointer(c0)
	}
	return done(&n.off, b.StoreVTable(offs[:]))
}

// ToBytes serializes the graph under root.
func ToBytes(root *ProfilesData) []byte {
	pass++
	b := dagr.NewBuilder(0)
	off := dagr.NodeOffset(storeProfilesData(b, root))
	b.StoreLEB(uint64(b.Cursor()-off) << 2)
	return b.MakeData()
}

// AppendTo is ToBytes into a reused builder (reset first), appended to dst: no buffer
// growth and no final copy per encode.
func AppendTo(b *dagr.Builder, dst []byte, root *ProfilesData) []byte {
	pass++
	b.Reset()
	off := dagr.NodeOffset(storeProfilesData(b, root))
	b.StoreLEB(uint64(b.Cursor()-off) << 2)
	return b.AppendTo(dst)
}
