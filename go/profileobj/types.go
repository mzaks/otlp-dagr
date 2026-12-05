// Package profileobj is an EXPERIMENT (spec/38 §2.6.1): OtlpProfilesGraph built as an
// ordinary object graph — Go structs that point at each other — and written by a
// serializer over those objects, in place of the generated arena. It is hand-written for
// this one schema, to answer one question before anything is generated: how much of the
// graph's encode cost is the arena?
//
// A shared node is shared by POINTER: two fields holding the same *Function write one
// Function. The serializer keeps a node's buffer offset in the node itself (`off`), so
// "have I written this one?" is a field read, not a map lookup. The offset is stamped
// with the pass that wrote it, so a graph can be serialized any number of times.
//
// Limits of the prototype, on purpose: a zero scalar / empty string / empty slice is an
// ABSENT field (the arena has presence bits; the pdata bridge never sets a zero, so the
// bytes agree), and a cycle panics (this schema has none; the arena late-binds them).
package profileobj

type AnyKind uint8

const (
	AnyNone AnyKind = iota
	AnyString
	AnyBool
	AnyInt
	AnyDouble
	AnyArray
	AnyKvlist
	AnyBytes
	AnyStrindex
)

// AnyValue is the union. Arr elements with Kind == AnyNone are absent ([AnyValue?]).
type AnyValue struct {
	Kind  AnyKind
	Bool  bool
	Int   int64
	F     float64
	Str   string
	Bytes []byte
	Arr   []AnyValue
	Kv    []*KeyValue
}

type KeyValue struct {
	Key         string
	Value       AnyValue
	KeyStrindex int32
	off         int
}

type InstrumentationScope struct {
	Name, Version          string
	Attributes             []*KeyValue
	DroppedAttributesCount uint32
	off                    int
}

type EntityRef struct {
	SchemaURL, Type         string
	IDKeys, DescriptionKeys []string
	off                     int
}

type Resource struct {
	Attributes             []*KeyValue
	DroppedAttributesCount uint32
	EntityRefs             []*EntityRef
	off                    int
}

type ProfilesData struct {
	ResourceProfiles []*ResourceProfiles
	off              int
}

type ResourceProfiles struct {
	Resource      *Resource
	ScopeProfiles []*ScopeProfiles
	SchemaURL     string
	off           int
}

type ScopeProfiles struct {
	Scope     *InstrumentationScope
	Profiles  []*Profile
	SchemaURL string
	off       int
}

type ValueType struct {
	Type, Unit string
	off        int
}

type Profile struct {
	SampleType             *ValueType
	Samples                []*Sample
	TimeUnixNano           uint64
	DurationNano           uint64
	PeriodType             *ValueType
	Period                 int64
	ProfileID              []byte
	DroppedAttributesCount uint32
	OriginalPayloadFormat  string
	OriginalPayload        []byte
	Attributes             []*KeyValueAndUnit
	off                    int
}

type Sample struct {
	Stack              *Stack
	Attributes         []*KeyValueAndUnit
	Link               *Link
	Values             []int64
	TimestampsUnixNano []uint64
	off                int
}

type Stack struct {
	Locations []*Location
	off       int
}

type Location struct {
	Mapping    *Mapping
	Address    uint64
	Lines      []*Line
	Attributes []*KeyValueAndUnit
	off        int
}

type Line struct {
	Function *Function
	Line     int64
	Column   int64
	off      int
}

type Function struct {
	Name, SystemName, Filename string
	StartLine                  int64
	off                        int
}

type Mapping struct {
	MemoryStart, MemoryLimit, FileOffset uint64
	Filename                             string
	Attributes                           []*KeyValueAndUnit
	off                                  int
}

type Link struct {
	TraceID, SpanID []byte
	off             int
}

type KeyValueAndUnit struct {
	Key   string
	Value AnyValue
	Unit  string
	off   int
}
