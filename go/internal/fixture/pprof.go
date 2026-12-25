package fixture

import (
	"fmt"
	"math/rand"

	"github.com/google/pprof/profile"
)

// Pprof is a CPU profile with one sample type, as a run of one program gives it: every seed
// picks other stacks from the same code. Its two mappings are loaded shift bytes further up.
func Pprof(seed int64, shift uint64, samples int) *profile.Profile {
	r := rand.New(rand.NewSource(seed))
	maps := []*profile.Mapping{
		{ID: 1, Start: 0x100000 + shift, Limit: 0x900000 + shift, File: "/usr/bin/service", BuildID: "b1"},
		{ID: 2, Start: 0x7f0000000000 + shift, Limit: 0x7f0000010123 + shift, Offset: 0x1000, File: "/lib/libc.so"},
	}
	p := &profile.Profile{SampleType: []*profile.ValueType{{Type: "cpu", Unit: "nanoseconds"}}, PeriodType: &profile.ValueType{Type: "cpu", Unit: "nanoseconds"},
		Period: 10_000_000, TimeNanos: 1_700_000_000_000_000_000 + seed*60_000_000_000, DurationNanos: 60_000_000_000, Mapping: maps}
	for i := 0; i < 40; i++ {
		p.Function = append(p.Function, &profile.Function{ID: uint64(i + 1), Name: fmt.Sprintf("pkg.f%d", i), SystemName: fmt.Sprintf("pkg.f%d", i),
			Filename: fmt.Sprintf("file%d.go", i%7), StartLine: int64(i * 10)})
	}
	for i := 0; i < 90; i++ {
		m := maps[i%10/9]
		l := &profile.Location{ID: uint64(i + 1), Mapping: m, Address: m.Start + uint64(i)*0x40}
		for k := 0; k <= i%3; k++ { // inlined calls
			l.Line = append(l.Line, profile.Line{Function: p.Function[(i+k*5)%40], Line: int64(i*10 + k), Column: int64(k)})
		}
		p.Location = append(p.Location, l)
	}
	p.Location = append(p.Location, &profile.Location{ID: 91, Address: 0x42}) // of no mapping, without symbols
	for i := 0; i < samples; i++ {
		s := &profile.Sample{Value: []int64{int64(1+r.Intn(5)) * 10_000_000}}
		for d := 1 + r.Intn(12); d > 0; d-- {
			s.Location = append(s.Location, p.Location[r.Intn(91)])
		}
		switch r.Intn(4) {
		case 0, 1:
			s.Label = map[string][]string{"stage": {[]string{"read", "convert", "publish"}[r.Intn(3)]}}
		case 2:
			s.Label = map[string][]string{"stage": {"read"}, "more": {"b", "a"}}
			s.NumLabel, s.NumUnit = map[string][]int64{"bytes": {int64(r.Intn(3))}}, map[string][]string{"bytes": {"bytes"}}
		}
		p.Sample = append(p.Sample, s)
	}
	if err := p.CheckValid(); err != nil {
		panic(err)
	}
	return p
}
