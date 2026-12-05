package profileobj

import (
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pprofile"
)

// FromProfiles builds the object graph: profilegraphbridge.ToArena with `a.New{N}()` +
// setters replaced by struct literals. Same memoisation (one map per dictionary table),
// so the two bridges differ only in what a node IS.
func FromProfiles(pd pprofile.Profiles) *ProfilesData {
	dc := pd.Dictionary()
	e := &encoder{dc: dc, str: dc.StringTable(),
		fns: map[int32]*Function{}, maps: map[int32]*Mapping{}, locs: map[int32]*Location{},
		stacks: map[int32]*Stack{}, links: map[int32]*Link{}, attrs: map[int32]*KeyValueAndUnit{}}
	root := &ProfilesData{}
	rps := pd.ResourceProfiles()
	for i := 0; i < rps.Len(); i++ {
		rp := rps.At(i)
		n := &ResourceProfiles{Resource: e.resource(rp.Resource()), SchemaURL: rp.SchemaUrl()}
		sps := rp.ScopeProfiles()
		for j := 0; j < sps.Len(); j++ {
			sp := sps.At(j)
			sn := &ScopeProfiles{Scope: e.scope(sp.Scope()), SchemaURL: sp.SchemaUrl()}
			ps := sp.Profiles()
			if ps.Len() > 0 {
				sn.Profiles = make([]*Profile, 0, ps.Len())
				for k := 0; k < ps.Len(); k++ {
					sn.Profiles = append(sn.Profiles, e.profile(ps.At(k)))
				}
			}
			n.ScopeProfiles = append(n.ScopeProfiles, sn)
		}
		root.ResourceProfiles = append(root.ResourceProfiles, n)
	}
	return root
}

// ToBytes is the whole encode: pdata -> objects -> bytes.
func ProfilesToBytes(pd pprofile.Profiles) []byte { return ToBytes(FromProfiles(pd)) }

type encoder struct {
	dc  pprofile.ProfilesDictionary
	str pcommon.StringSlice

	fns    map[int32]*Function
	maps   map[int32]*Mapping
	locs   map[int32]*Location
	stacks map[int32]*Stack
	links  map[int32]*Link
	attrs  map[int32]*KeyValueAndUnit
}

func (e *encoder) s(i int32) string {
	if i <= 0 || int(i) >= e.str.Len() {
		return ""
	}
	return e.str.At(int(i))
}

func (e *encoder) valueType(v pprofile.ValueType) *ValueType {
	if v.TypeStrindex() == 0 && v.UnitStrindex() == 0 {
		return nil
	}
	return &ValueType{Type: e.s(v.TypeStrindex()), Unit: e.s(v.UnitStrindex())}
}

func (e *encoder) profile(p pprofile.Profile) *Profile {
	n := &Profile{
		SampleType: e.valueType(p.SampleType()), PeriodType: e.valueType(p.PeriodType()),
		TimeUnixNano: uint64(p.Time()), DurationNano: p.DurationNano(), Period: p.Period(),
		DroppedAttributesCount: p.DroppedAttributesCount(),
		OriginalPayloadFormat:  p.OriginalPayloadFormat(),
		Attributes:             e.attrList(p.AttributeIndices()),
	}
	if id := p.ProfileID(); !id.IsEmpty() {
		n.ProfileID = append([]byte(nil), id[:]...)
	}
	if v := p.OriginalPayload(); v.Len() > 0 {
		n.OriginalPayload = v.AsRaw()
	}
	ss := p.Samples()
	if ss.Len() > 0 {
		n.Samples = make([]*Sample, 0, ss.Len())
		for i := 0; i < ss.Len(); i++ {
			s := ss.At(i)
			sn := &Sample{Stack: e.stack(s.StackIndex()), Attributes: e.attrList(s.AttributeIndices()),
				Link: e.link(s.LinkIndex())}
			if v := s.Values(); v.Len() > 0 {
				sn.Values = v.AsRaw()
			}
			if v := s.TimestampsUnixNano(); v.Len() > 0 {
				sn.TimestampsUnixNano = v.AsRaw()
			}
			n.Samples = append(n.Samples, sn)
		}
	}
	return n
}

func (e *encoder) stack(i int32) *Stack {
	if i <= 0 || int(i) >= e.dc.StackTable().Len() {
		return nil
	}
	if n, ok := e.stacks[i]; ok {
		return n
	}
	n := &Stack{}
	li := e.dc.StackTable().At(int(i)).LocationIndices()
	if li.Len() > 0 {
		n.Locations = make([]*Location, 0, li.Len())
		for j := 0; j < li.Len(); j++ {
			n.Locations = append(n.Locations, e.location(li.At(j)))
		}
	}
	e.stacks[i] = n
	return n
}

func (e *encoder) location(i int32) *Location {
	if n, ok := e.locs[i]; ok {
		return n
	}
	n := &Location{}
	e.locs[i] = n
	if i <= 0 || int(i) >= e.dc.LocationTable().Len() {
		return n
	}
	l := e.dc.LocationTable().At(int(i))
	n.Mapping, n.Address = e.mapping(l.MappingIndex()), l.Address()
	if ls := l.Lines(); ls.Len() > 0 {
		n.Lines = make([]*Line, 0, ls.Len())
		for j := 0; j < ls.Len(); j++ {
			ln := ls.At(j)
			n.Lines = append(n.Lines, &Line{Function: e.function(ln.FunctionIndex()), Line: ln.Line(), Column: ln.Column()})
		}
	}
	n.Attributes = e.attrList(l.AttributeIndices())
	return n
}

func (e *encoder) mapping(i int32) *Mapping {
	if i <= 0 || int(i) >= e.dc.MappingTable().Len() {
		return nil
	}
	if n, ok := e.maps[i]; ok {
		return n
	}
	m := e.dc.MappingTable().At(int(i))
	n := &Mapping{MemoryStart: m.MemoryStart(), MemoryLimit: m.MemoryLimit(), FileOffset: m.FileOffset(),
		Filename: e.s(m.FilenameStrindex()), Attributes: e.attrList(m.AttributeIndices())}
	e.maps[i] = n
	return n
}

func (e *encoder) function(i int32) *Function {
	if i <= 0 || int(i) >= e.dc.FunctionTable().Len() {
		return nil
	}
	if n, ok := e.fns[i]; ok {
		return n
	}
	f := e.dc.FunctionTable().At(int(i))
	n := &Function{Name: e.s(f.NameStrindex()), SystemName: e.s(f.SystemNameStrindex()),
		Filename: e.s(f.FilenameStrindex()), StartLine: f.StartLine()}
	e.fns[i] = n
	return n
}

func (e *encoder) link(i int32) *Link {
	if i <= 0 || int(i) >= e.dc.LinkTable().Len() {
		return nil
	}
	if n, ok := e.links[i]; ok {
		return n
	}
	l := e.dc.LinkTable().At(int(i))
	n := &Link{}
	if id := l.TraceID(); !id.IsEmpty() {
		n.TraceID = append([]byte(nil), id[:]...)
	}
	if id := l.SpanID(); !id.IsEmpty() {
		n.SpanID = append([]byte(nil), id[:]...)
	}
	e.links[i] = n
	return n
}

func (e *encoder) attrList(idx pcommon.Int32Slice) []*KeyValueAndUnit {
	if idx.Len() == 0 {
		return nil
	}
	out := make([]*KeyValueAndUnit, 0, idx.Len())
	for j := 0; j < idx.Len(); j++ {
		out = append(out, e.attr(idx.At(j)))
	}
	return out
}

func (e *encoder) attr(i int32) *KeyValueAndUnit {
	if n, ok := e.attrs[i]; ok {
		return n
	}
	n := &KeyValueAndUnit{}
	e.attrs[i] = n
	if i <= 0 || int(i) >= e.dc.AttributeTable().Len() {
		return n
	}
	kv := e.dc.AttributeTable().At(int(i))
	n.Key, n.Value, n.Unit = e.s(kv.KeyStrindex()), e.value(kv.Value()), e.s(kv.UnitStrindex())
	return n
}

func (e *encoder) resource(r pcommon.Resource) *Resource {
	return &Resource{Attributes: e.keyValues(r.Attributes()), DroppedAttributesCount: r.DroppedAttributesCount()}
}

func (e *encoder) scope(s pcommon.InstrumentationScope) *InstrumentationScope {
	return &InstrumentationScope{Name: s.Name(), Version: s.Version(),
		Attributes: e.keyValues(s.Attributes()), DroppedAttributesCount: s.DroppedAttributesCount()}
}

func (e *encoder) keyValues(m pcommon.Map) []*KeyValue {
	if m.Len() == 0 {
		return nil
	}
	out := make([]*KeyValue, 0, m.Len())
	for k, v := range m.All() {
		out = append(out, &KeyValue{Key: k, Value: e.value(v)})
	}
	return out
}

func (e *encoder) value(v pcommon.Value) AnyValue {
	switch v.Type() {
	case pcommon.ValueTypeStr:
		return AnyValue{Kind: AnyString, Str: v.Str()}
	case pcommon.ValueTypeInt:
		return AnyValue{Kind: AnyInt, Int: v.Int()}
	case pcommon.ValueTypeDouble:
		return AnyValue{Kind: AnyDouble, F: v.Double()}
	case pcommon.ValueTypeBool:
		return AnyValue{Kind: AnyBool, Bool: v.Bool()}
	case pcommon.ValueTypeBytes:
		return AnyValue{Kind: AnyBytes, Bytes: v.Bytes().AsRaw()}
	case pcommon.ValueTypeSlice:
		s := v.Slice()
		out := make([]AnyValue, 0, s.Len())
		for i := 0; i < s.Len(); i++ {
			out = append(out, e.value(s.At(i)))
		}
		return AnyValue{Kind: AnyArray, Arr: out}
	case pcommon.ValueTypeMap:
		return AnyValue{Kind: AnyKvlist, Kv: e.keyValues(v.Map())}
	}
	return AnyValue{}
}
