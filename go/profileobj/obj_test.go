package profileobj

import (
	"bytes"
	"testing"

	"otlpdagr/internal/fixture"
	"otlpdagr/profilegraphbridge"
	gg "otlpgen/otlpprofilesgraph"
)

// The gate: the object path writes the arena path's bytes, on batches of several shapes.
func TestSameBytesAsTheArena(t *testing.T) {
	for _, c := range [][3]int{{2000, 400, 200}, {1, 1, 1}, {50, 7, 3}, {5000, 1200, 900}} {
		pd := fixture.ProfilesBatch(c[0], c[1], c[2])
		want := profilegraphbridge.ToBytes(pd)
		root := FromProfiles(pd)
		got := ToBytes(root)
		if again := ToBytes(root); !bytes.Equal(again, got) {
			t.Fatalf("%v: a second serialization of one graph differs", c)
		}
		d := NewDirect()
		for range 2 { // a second encode on the same Direct: its tables are reset
			if direct := d.AppendTo(nil, pd); !bytes.Equal(direct, want) {
				t.Fatalf("%v: the direct writer wrote %d bytes, the arena %d", c, len(direct), len(want))
			}
		}
		if !bytes.Equal(got, want) {
			i := 0
			for i < len(got) && i < len(want) && got[len(got)-1-i] == want[len(want)-1-i] {
				i++
			}
			t.Fatalf("%v: %d bytes, the arena wrote %d; they agree on the last %d", c, len(got), len(want), i)
		}
	}
}

// The generated reference builder writes the same GRAPH in another order: read into an
// arena and written again, its bytes are the arena path's. Its own bytes are stable, and a
// reused builder repeats them.
func TestRefsBuildTheSameGraph(t *testing.T) {
	d := NewRefs()
	for _, c := range [][3]int{{2000, 400, 200}, {1, 1, 1}, {50, 7, 3}, {5000, 1200, 900}} {
		pd := fixture.ProfilesBatch(c[0], c[1], c[2])
		want := profilegraphbridge.ToBytes(pd)
		got := d.AppendTo(nil, pd)
		if again := d.AppendTo(nil, pd); !bytes.Equal(again, got) {
			t.Fatalf("%v: a second encode on the same builder differs", c)
		}
		a, err := gg.RestoreOtlpProfilesGraph(got)
		if err != nil {
			t.Fatalf("%v: the arena refuses the reference builder's bytes: %v", c, err)
		}
		root, ok := a.Root()
		if !ok {
			t.Fatalf("%v: no root", c)
		}
		if re := gg.ToBytesOtlpProfilesGraph(root, 0); !bytes.Equal(re, want) {
			t.Fatalf("%v: re-encoded %d bytes, the arena path wrote %d", c, len(re), len(want))
		}
		t.Logf("%v: reference builder %d bytes, arena %d", c, len(got), len(want))
	}
}
