//go:build unix

package shmpoll

import (
	"os"
	"path/filepath"
	"testing"

	mr "otlpgen/metricsregion"

	"otlpdagr/shmdirect"
)

// What an app recorded after the last poll arrives after it stopped, once, and its files go.
func TestRetiredAppIsReadOnceMore(t *testing.T) {
	dir := t.TempDir()
	r := New(dir)
	defer r.Close()
	poll := func() (got []int64) {
		r.Poll(func(_ string, s mr.State) { got = append(got, s.Points(0).IntValue()) })
		return got
	}
	for round := int64(0); round < 2; round++ { // the same name again after a restart
		p, err := shmdirect.NewProvider(filepath.Join(dir, "app.dagrshm"), "svc")
		if err != nil {
			t.Fatal(err)
		}
		c, _ := p.Int64Counter("s", "n", "")
		c.Add(5)
		if got := poll(); len(got) != 1 || got[0] != 5 {
			t.Fatalf("running: %v", got)
		}
		c.Add(37)
		if err := p.Retire(); err != nil {
			t.Fatal(err)
		}
		if got := poll(); len(got) != 1 || got[0] != 42 {
			t.Fatalf("stopped: %v, want [42]", got)
		}
		if got := poll(); len(got) != 0 {
			t.Fatalf("read again: %v", got)
		}
		if left, _ := os.ReadDir(dir); len(left) != 0 || r.Open() != 0 {
			t.Fatalf("%d files left, %d mapped", len(left), r.Open())
		}
	}
}
