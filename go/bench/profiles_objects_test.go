package bench

// profiles_objects_test.go — spec/38 §2.6.1: the graph's encode through an ordinary object
// graph (package profileobj) beside the generated arena, split into its two halves.
//
//	go test ./bench -run '^$' -bench 'ProfilesObjects' -benchmem

import (
	"testing"

	"go.opentelemetry.io/collector/pdata/pprofile"

	"otlpdagr/profilegraphbridge"
	"otlpdagr/profileobj"
	"otlpgen/dagr"
	gg "otlpgen/otlpprofilesgraph"
)

var (
	objBuilder = dagr.NewBuilder(0)
	objBuf     []byte

	directWriter = profileobj.NewDirect()
	refsWriter   = profileobj.NewRefs()

	builtArena   = profilegraphbridge.ToArena(gg.NewArena(), profilesIn)
	builtObjects = profileobj.FromProfiles(profilesIn)
)

func BenchmarkProfilesObjects(b *testing.B) {
	for _, c := range []struct {
		name string
		fn   func()
	}{
		{"proto/encode", func() { sinkAny, _ = (&pprofile.ProtoMarshaler{}).MarshalProfiles(profilesIn) }},
		{"arena/encode", func() { sinkAny = profilegraphbridge.ToBytes(profilesIn) }},
		{"arena/build", func() { sinkAny = profilegraphbridge.ToArena(gg.NewArena(), profilesIn) }},
		{"objects/encode", func() { sinkAny = profileobj.ProfilesToBytes(profilesIn) }},
		{"objects/build", func() { sinkAny = profileobj.FromProfiles(profilesIn) }},
		{"objects/encode-reused-builder", func() {
			objBuf = profileobj.AppendTo(objBuilder, objBuf[:0], profileobj.FromProfiles(profilesIn))
		}},
		{"arena/encode-reused-builder", func() {
			objBuf = gg.AppendToOtlpProfilesGraph(objBuilder, objBuf[:0], profilegraphbridge.ToArena(gg.NewArena(), profilesIn))
		}},
		{"arena/serialize-only", func() { objBuf = gg.AppendToOtlpProfilesGraph(objBuilder, objBuf[:0], builtArena) }},
		{"objects/serialize-only", func() { objBuf = profileobj.AppendTo(objBuilder, objBuf[:0], builtObjects) }},
		{"direct/encode", func() { objBuf = directWriter.AppendTo(objBuf[:0], profilesIn) }},
		{"refs/encode", func() { objBuf = refsWriter.AppendTo(objBuf[:0], profilesIn) }},
	} {
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				c.fn()
			}
		})
	}
}
