package profileobj

import (
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pprofile"

	"otlpgen/dagr"
	r "otlpgen/otlpprofilesgraphrefs"
)

// Refs encodes pdata through the GENERATED reference builder (spec/51): every node is
// written by a `Put{Node}` the moment its fields are known, and what the bridge keeps is
// one reference per dictionary index. It is `Direct` with the hand-written stores replaced
// by generated ones.
//
// Its bytes are not the arena's: a node's children are written before the node's own
// strings and arrays here, the arena interleaves them. Same graph (gate: restored into an
// arena and written again, it is the arena's bytes).
type Refs struct {
	w   *r.OtlpProfilesGraphRefBuilder
	dc  pprofile.ProfilesDictionary
	str pcommon.StringSlice

	fns    []r.Function
	maps   []r.Mapping
	locs   []r.Location
	stacks []r.Stack
	links  []r.Link
	attrs  []r.KeyValueAndUnit

	// scratch for the arrays handed to a Put (read during that call only)
	sLocs    []r.Location
	sLines   []r.Line
	sAttrs   []r.KeyValueAndUnit
	sSamples []r.Sample
	sKV      []r.KeyValue
	u64      []uint64
	i64      []int64
}

func NewRefs() *Refs { return &Refs{w: r.NewOtlpProfilesGraphRefBuilder()} }

func cleared[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	s = s[:n]
	clear(s)
	return s
}

func some[T comparable](v T) dagr.Opt[T] {
	var zero T
	if v == zero {
		return dagr.Opt[T]{}
	}
	return dagr.Some(v)
}

func someSlice[T any](v []T) dagr.Opt[[]T] {
	if len(v) == 0 {
		return dagr.Opt[[]T]{}
	}
	return dagr.Some(v)
}

// AppendTo encodes pd and appends the bytes to dst.
func (d *Refs) AppendTo(dst []byte, pd pprofile.Profiles) []byte {
	w := d.w
	w.Reset()
	d.dc = pd.Dictionary()
	d.str = d.dc.StringTable()
	d.fns = cleared(d.fns, d.dc.FunctionTable().Len())
	d.maps = cleared(d.maps, d.dc.MappingTable().Len())
	d.locs = cleared(d.locs, max(d.dc.LocationTable().Len(), 1))
	d.stacks = cleared(d.stacks, d.dc.StackTable().Len())
	d.links = cleared(d.links, d.dc.LinkTable().Len())
	d.attrs = cleared(d.attrs, max(d.dc.AttributeTable().Len(), 1))

	var rps []r.ResourceProfiles
	for i := 0; i < pd.ResourceProfiles().Len(); i++ {
		rp := pd.ResourceProfiles().At(i)
		var sps []r.ScopeProfiles
		for j := 0; j < rp.ScopeProfiles().Len(); j++ {
			sp := rp.ScopeProfiles().At(j)
			var ps []r.Profile
			for k := 0; k < sp.Profiles().Len(); k++ {
				ps = append(ps, d.profile(sp.Profiles().At(k)))
			}
			s := sp.Scope()
			scope := w.PutInstrumentationScope(r.InstrumentationScopeFields{
				Name: some(s.Name()), Version: some(s.Version()),
				Attributes:             someSlice(d.keyValues(s.Attributes())),
				DroppedAttributesCount: some(s.DroppedAttributesCount())})
			sps = append(sps, w.PutScopeProfiles(r.ScopeProfilesFields{
				Scope: dagr.Some(scope), Profiles: someSlice(ps), SchemaURL: some(sp.SchemaUrl())}))
		}
		res := w.PutResource(r.ResourceFields{
			Attributes:             someSlice(d.keyValues(rp.Resource().Attributes())),
			DroppedAttributesCount: some(rp.Resource().DroppedAttributesCount())})
		rps = append(rps, w.PutResourceProfiles(r.ResourceProfilesFields{
			Resource: dagr.Some(res), ScopeProfiles: someSlice(sps), SchemaURL: some(rp.SchemaUrl())}))
	}
	return w.FinishAppend(dst, w.PutProfilesData(r.ProfilesDataFields{ResourceProfiles: someSlice(rps)}))
}

func (d *Refs) s(i int32) dagr.Opt[string] {
	if i <= 0 || int(i) >= d.str.Len() {
		return dagr.Opt[string]{}
	}
	return some(d.str.At(int(i)))
}

func (d *Refs) keyValues(m pcommon.Map) []r.KeyValue {
	d.sKV = d.sKV[:0]
	for k, v := range m.All() {
		val := d.any(v) // a Map / Slice value puts its own KeyValues: not through sKV
		d.sKV = append(d.sKV, d.w.PutKeyValue(r.KeyValueFields{Key: some(k), Value: val}))
	}
	return d.sKV
}

func (d *Refs) any(v pcommon.Value) dagr.Opt[r.AnyValueValue] {
	switch v.Type() {
	case pcommon.ValueTypeStr:
		return dagr.Some(r.AnyValueStringValue(v.Str()))
	case pcommon.ValueTypeInt:
		return dagr.Some(r.AnyValueIntValue(v.Int()))
	case pcommon.ValueTypeDouble:
		return dagr.Some(r.AnyValueDoubleValue(v.Double()))
	case pcommon.ValueTypeBool:
		return dagr.Some(r.AnyValueBoolValue(v.Bool()))
	case pcommon.ValueTypeBytes:
		return dagr.Some(r.AnyValueBytesValue(v.Bytes().AsRaw()))
	case pcommon.ValueTypeSlice:
		var l r.AnyValueList
		for i := 0; i < v.Slice().Len(); i++ {
			l = append(l, d.any(v.Slice().At(i)))
		}
		return dagr.Some(r.AnyValueArrayValue(l))
	case pcommon.ValueTypeMap:
		var kvs []r.KeyValue
		for k, e := range v.Map().All() {
			kvs = append(kvs, d.w.PutKeyValue(r.KeyValueFields{Key: some(k), Value: d.any(e)}))
		}
		return dagr.Some(r.AnyValueKvlistValue(kvs))
	}
	return dagr.Opt[r.AnyValueValue]{}
}

func (d *Refs) valueType(v pprofile.ValueType) dagr.Opt[r.ValueType] {
	if v.TypeStrindex() == 0 && v.UnitStrindex() == 0 {
		return dagr.Opt[r.ValueType]{}
	}
	return dagr.Some(r.ValueType{Type: d.s(v.TypeStrindex()), Unit: d.s(v.UnitStrindex())})
}

func (d *Refs) attrList(idx pcommon.Int32Slice) dagr.Opt[[]r.KeyValueAndUnit] {
	d.sAttrs = d.sAttrs[:0]
	for j := 0; j < idx.Len(); j++ {
		d.sAttrs = append(d.sAttrs, d.attr(idx.At(j)))
	}
	return someSlice(d.sAttrs)
}

func (d *Refs) profile(p pprofile.Profile) r.Profile {
	ss := p.Samples()
	d.sSamples = d.sSamples[:0]
	for i := 0; i < ss.Len(); i++ {
		d.sSamples = append(d.sSamples, d.sample(ss.At(i)))
	}
	f := r.ProfileFields{
		SampleType: d.valueType(p.SampleType()), PeriodType: d.valueType(p.PeriodType()),
		Samples:      someSlice(d.sSamples),
		TimeUnixNano: some(uint64(p.Time())), DurationNano: some(p.DurationNano()), Period: some(p.Period()),
		DroppedAttributesCount: some(p.DroppedAttributesCount()),
		OriginalPayloadFormat:  some(p.OriginalPayloadFormat()),
		OriginalPayload:        someSlice(p.OriginalPayload().AsRaw()),
		Attributes:             d.attrList(p.AttributeIndices()),
	}
	if id := p.ProfileID(); !id.IsEmpty() {
		f.ProfileID = dagr.Some(id[:])
	}
	return d.w.PutProfile(f)
}

func (d *Refs) sample(s pprofile.Sample) r.Sample {
	f := r.SampleFields{Stack: d.stack(s.StackIndex()), Link: d.link(s.LinkIndex())}
	if ts := s.TimestampsUnixNano(); ts.Len() > 0 {
		d.u64 = d.u64[:0]
		for j := 0; j < ts.Len(); j++ {
			d.u64 = append(d.u64, ts.At(j))
		}
		f.TimestampsUnixNano = dagr.Some(d.u64)
	}
	if vs := s.Values(); vs.Len() > 0 {
		d.i64 = d.i64[:0]
		for j := 0; j < vs.Len(); j++ {
			d.i64 = append(d.i64, vs.At(j))
		}
		f.Values = dagr.Some(d.i64)
	}
	f.Attributes = d.attrList(s.AttributeIndices())
	return d.w.PutSample(f)
}

func (d *Refs) stack(i int32) dagr.Opt[r.Stack] {
	if i <= 0 || int(i) >= len(d.stacks) {
		return dagr.Opt[r.Stack]{}
	}
	if d.stacks[i] == (r.Stack{}) {
		li := d.dc.StackTable().At(int(i)).LocationIndices()
		// every location first: a location's own lists use other scratch than sLocs
		for j := 0; j < li.Len(); j++ {
			d.location(li.At(j))
		}
		d.sLocs = d.sLocs[:0]
		for j := 0; j < li.Len(); j++ {
			d.sLocs = append(d.sLocs, d.location(li.At(j)))
		}
		d.stacks[i] = d.w.PutStack(r.StackFields{Locations: someSlice(d.sLocs)})
	}
	return dagr.Some(d.stacks[i])
}

func (d *Refs) location(i int32) r.Location {
	if i <= 0 || int(i) >= d.dc.LocationTable().Len() {
		i = 0
	}
	if d.locs[i] != (r.Location{}) {
		return d.locs[i]
	}
	var f r.LocationFields
	if i > 0 {
		l := d.dc.LocationTable().At(int(i))
		f.Mapping, f.Address = d.mapping(l.MappingIndex()), some(l.Address())
		d.sLines = d.sLines[:0]
		for j := 0; j < l.Lines().Len(); j++ {
			ln := l.Lines().At(j)
			d.sLines = append(d.sLines, d.w.PutLine(r.LineFields{
				Function: d.function(ln.FunctionIndex()), Line: some(ln.Line()), Column: some(ln.Column())}))
		}
		f.Lines = someSlice(d.sLines)
		f.Attributes = d.attrList(l.AttributeIndices())
	}
	d.locs[i] = d.w.PutLocation(f)
	return d.locs[i]
}

func (d *Refs) function(i int32) dagr.Opt[r.Function] {
	if i <= 0 || int(i) >= len(d.fns) {
		return dagr.Opt[r.Function]{}
	}
	if d.fns[i] == (r.Function{}) {
		f := d.dc.FunctionTable().At(int(i))
		d.fns[i] = d.w.PutFunction(r.FunctionFields{Name: d.s(f.NameStrindex()),
			SystemName: d.s(f.SystemNameStrindex()), Filename: d.s(f.FilenameStrindex()),
			StartLine: some(f.StartLine())})
	}
	return dagr.Some(d.fns[i])
}

func (d *Refs) mapping(i int32) dagr.Opt[r.Mapping] {
	if i <= 0 || int(i) >= len(d.maps) {
		return dagr.Opt[r.Mapping]{}
	}
	if d.maps[i] == (r.Mapping{}) {
		m := d.dc.MappingTable().At(int(i))
		d.maps[i] = d.w.PutMapping(r.MappingFields{MemoryStart: some(m.MemoryStart()),
			MemoryLimit: some(m.MemoryLimit()), FileOffset: some(m.FileOffset()),
			Filename: d.s(m.FilenameStrindex()), Attributes: d.attrList(m.AttributeIndices())})
	}
	return dagr.Some(d.maps[i])
}

func (d *Refs) link(i int32) dagr.Opt[r.Link] {
	if i <= 0 || int(i) >= len(d.links) {
		return dagr.Opt[r.Link]{}
	}
	if d.links[i] == (r.Link{}) {
		l := d.dc.LinkTable().At(int(i))
		var f r.LinkFields
		if id := l.TraceID(); !id.IsEmpty() {
			f.TraceID = dagr.Some(id[:])
		}
		if id := l.SpanID(); !id.IsEmpty() {
			f.SpanID = dagr.Some(id[:])
		}
		d.links[i] = d.w.PutLink(f)
	}
	return dagr.Some(d.links[i])
}

func (d *Refs) attr(i int32) r.KeyValueAndUnit {
	if i <= 0 || int(i) >= d.dc.AttributeTable().Len() {
		i = 0
	}
	if d.attrs[i] != (r.KeyValueAndUnit{}) {
		return d.attrs[i]
	}
	var f r.KeyValueAndUnitFields
	if i > 0 {
		kv := d.dc.AttributeTable().At(int(i))
		f = r.KeyValueAndUnitFields{Key: d.s(kv.KeyStrindex()), Value: d.any(kv.Value()), Unit: d.s(kv.UnitStrindex())}
	}
	d.attrs[i] = d.w.PutKeyValueAndUnit(f)
	return d.attrs[i]
}
