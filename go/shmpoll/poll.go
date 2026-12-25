//go:build unix

// Package shmpoll reads the shared-memory metrics regions in a directory (Dagr spec/38
// §7.1): it maps each region once, snapshots it under its seqlock, overlays the live values
// of direct instruments, and hands the snapshot to a consumer. The collector's `dagrshm`
// receiver and the Dagr-native backend (cmd/dagrobs) both read through it.
package shmpoll

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"

	mr "otlpgen/metricsregion"
	mv "otlpgen/metricsvalues"

	"otlpdagr/shm"
	"otlpdagr/shmdirect"
)

type region struct {
	r       *shm.Region
	vals    *shm.Mapping // a direct-instrument app's values (shmdirect), else nil
	copies  []mv.Values  // vals' per-core copies
	ino     uint64
	exports uint64 // the last export handed over
}

func (reg *region) close() {
	reg.r.Close()
	if reg.vals != nil {
		reg.vals.Close()
	}
}

// Poller holds the mapped regions of one directory. It is not safe for concurrent use.
type Poller struct {
	Dir        string
	Pattern    string        // region files in Dir ("*.dagrshm")
	Attempts   int           // bounds each seqlock read: a writer that died mid-write must not stall the rest (1000)
	StaleAfter time.Duration // skip an SDK exporter's region this long after its last export (5m)
	// Problem, if set, hears why a file was skipped.
	Problem func(path string, err error)

	open map[string]*region
	snap []byte
}

func New(dir string) *Poller {
	return &Poller{Dir: dir, Pattern: "*.dagrshm", Attempts: 1000, StaleAfter: 5 * time.Minute,
		open: map[string]*region{}, snap: make([]byte, mr.ByteSize)}
}

func (r *Poller) problem(path string, err error) {
	if r.Problem != nil {
		r.Problem(path, err)
	}
}

// Open is the number of regions mapped.
func (r *Poller) Open() int { return len(r.open) }

// Direct says whether path is mapped with a direct-instrument app's live values.
func (r *Poller) Direct(path string) bool {
	reg := r.open[path]
	return reg != nil && reg.vals != nil
}

// Poll calls fn with a snapshot of every region that has something new. The snapshot is
// valid until fn returns.
func (r *Poller) Poll(fn func(path string, s mr.State)) {
	paths, err := filepath.Glob(filepath.Join(r.Dir, r.Pattern))
	if err != nil {
		r.problem(r.Pattern, err)
		return
	}
	seen := make(map[string]bool, len(paths))
	for _, p := range paths {
		seen[p] = true
		reg, err := r.attach(p)
		if err != nil {
			r.problem(p, err)
			continue
		}
		s, err := reg.r.Snapshot(r.snap, r.Attempts)
		if err != nil {
			r.problem(p, err)
			continue
		}
		if reg.vals != nil {
			// direct instruments: the values change with no export, so a direct region is
			// handed over on every poll, as a scrape would be — and its last descriptor write
			// is when a stream was registered, not a sign of life
			OverlayValues(s, reg.copies, uint64(time.Now().UnixNano()))
		} else {
			if s.Exports() == reg.exports {
				continue // nothing new since the last time
			}
			if age := time.Since(time.Unix(0, int64(s.WriteUnixNano()))); r.StaleAfter > 0 && age > r.StaleAfter {
				continue
			}
		}
		reg.exports = s.Exports()
		fn(p, s)
	}
	r.finals(fn)
	for p, reg := range r.open { // files that went away: their apps shut down
		if !seen[p] {
			reg.close()
			delete(r.open, p)
		}
	}
}

// finals hands over the regions of apps that stopped (shmdirect.Retire) one last time, and
// removes them.
func (r *Poller) finals(fn func(path string, s mr.State)) {
	paths, _ := filepath.Glob(filepath.Join(r.Dir, r.Pattern+shmdirect.FinalSuffix))
	for _, p := range paths {
		reg, err := r.attach(p)
		if err != nil {
			r.problem(p, err)
			continue
		}
		delete(r.open, p)
		if reg.vals == nil { // caught between the two renames: next time
			reg.close()
			continue
		}
		s, err := reg.r.Snapshot(r.snap, r.Attempts)
		if err == nil {
			OverlayValues(s, reg.copies, uint64(time.Now().UnixNano()))
			fn(p, s)
		} else {
			r.problem(p, err)
		}
		reg.close()
		os.Remove(p)
		os.Remove(p + ".values")
	}
}

// attach maps p once, and again when the file under the name is a new one (the app
// restarted and Created its region anew).
func (r *Poller) attach(p string) (*region, error) {
	st, err := os.Stat(p)
	if err != nil {
		return nil, err
	}
	ino := uint64(st.Sys().(*syscall.Stat_t).Ino)
	if reg, ok := r.open[p]; ok {
		if reg.ino == ino {
			return reg, nil
		}
		reg.close()
		delete(r.open, p)
	}
	sr, err := shm.Open(p)
	if err != nil {
		return nil, err
	}
	reg := &region{r: sr, ino: ino}
	// a direct-instrument app writes its values next to the descriptors (shmdirect)
	if vm, err := shm.OpenMapping(p+".values", mv.ByteSize); err == nil {
		if copies, err := shmdirect.Values(vm.Mem); err == nil {
			reg.vals, reg.copies = vm, copies
		} else {
			r.problem(p, fmt.Errorf("foreign values file: %w", err))
			vm.Close()
		}
	}
	r.open[p] = reg
	return reg, nil
}

// Close unmaps every region.
func (r *Poller) Close() {
	for p, reg := range r.open {
		reg.close()
		delete(r.open, p)
	}
}
