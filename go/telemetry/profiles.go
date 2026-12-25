package telemetry

import (
	"bytes"
	"context"
	"runtime/pprof"
	"sync"
	"time"

	"github.com/google/pprof/profile"

	cb "otlpdagr/commonbridge"
	"otlpdagr/ingest"
	"otlpdagr/pprofbridge"
	"otlpdagr/spool"
	"otlpdagr/store"
	d "otlpgen/otlpprofilesdirect"
	"otlpgen/profilelog"
)

// ProfileExporter writes one profile.
type ProfileExporter interface {
	ExportProfile(p d.Profile, dict d.ProfilesDictionary) error
	Close() error
}

// Profiler profiles this process's CPU without a break and exports a profile every period. A
// sample's goroutine labels become its attributes: that is how a stage of the work is told
// from another (spec/53 §6).
type Profiler struct {
	exp  ProfileExporter
	stop chan struct{}
	done chan struct{}

	mu  sync.Mutex
	st  Stats // Recorded: samples; Batches: profiles
	gap time.Duration
	err error
}

// StartProfiler fails when the process is being profiled already: the runtime has one profiler.
func StartProfiler(exp ProfileExporter, every time.Duration) (*Profiler, error) {
	p := &Profiler{exp: exp, stop: make(chan struct{}), done: make(chan struct{})}
	buf := &bytes.Buffer{}
	if err := pprof.StartCPUProfile(buf); err != nil {
		return nil, err
	}
	go func() {
		defer close(p.done)
		pprof.SetGoroutineLabels(pprof.WithLabels(context.Background(), pprof.Labels("stage", "telemetry")))
		t := time.NewTicker(every)
		defer t.Stop()
		for last := false; !last; {
			select {
			case <-t.C:
			case <-p.stop:
				last = true
			}
			t0 := time.Now()
			pprof.StopCPUProfile() // returns once everything sampled is in buf
			full := buf
			if !last {
				buf = &bytes.Buffer{}
				if err := pprof.StartCPUProfile(buf); err != nil { // someone else's profile runs
					p.note(0, err)
					last = true
				}
				p.mu.Lock()
				p.gap += time.Since(t0)
				p.mu.Unlock()
			}
			p.export(full.Bytes())
		}
	}()
	return p, nil
}

func (p *Profiler) note(samples int, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.st.Recorded += int64(samples)
	if err != nil {
		p.st.Failed += int64(samples)
		p.err = err
		return
	}
	p.st.Exported += int64(samples)
	p.st.Batches++
}

func (p *Profiler) export(raw []byte) {
	src, err := profile.ParseData(raw)
	if err != nil {
		p.note(0, err)
		return
	}
	if len(src.Sample) == 0 {
		return
	}
	v, dict, err := pprofbridge.FromPprof(src, len(src.SampleType)-1) // cpu/nanoseconds
	if err == nil {
		err = p.exp.ExportProfile(v, dict)
	}
	p.note(len(src.Sample), err)
}

// Stats counts samples; gap is how long in all no profile was running.
func (p *Profiler) Stats() (st Stats, gap time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.st, p.gap
}

func (p *Profiler) Err() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}

// Close exports the profile that is running.
func (p *Profiler) Close() error {
	close(p.stop)
	<-p.done
	return p.exp.Close()
}

func resourceProfiles(res Resource, p d.Profile) []d.ResourceProfiles {
	e := NewEncoder(res)
	return []d.ResourceProfiles{{Resource: cb.Some(e.resource()),
		ScopeProfiles: cb.Some([]d.ScopeProfiles{{Scope: cb.Some(e.scope()), Profiles: cb.Some([]d.Profile{p})}})}}
}

// SpoolProfiles appends each profile to a ProfileLog spool.
type SpoolProfiles struct {
	r   *store.Ring
	res Resource
}

// NewSpoolProfiles is NewSpoolExporter for profiles.
func NewSpoolProfiles(path string, res Resource, maxBytes int64) (*SpoolProfiles, error) {
	r, _, err := store.OpenRingWith(path, spool.NewHeader(spool.Profiles, res.Instance), ringOptions(maxBytes))
	if err != nil {
		return nil, err
	}
	return &SpoolProfiles{r: r, res: res}, nil
}

func (e *SpoolProfiles) ExportProfile(p d.Profile, dict d.ProfilesDictionary) error {
	return e.r.AppendWith(func(w *spool.Writer) error {
		return w.AppendProfiles(profilelog.Batch{ReceivedUnixNano: uint64(time.Now().UnixNano()), SampleCount: uint32(len(p.Samples.V)),
			ResourceProfiles: resourceProfiles(e.res, p), Dictionary: cb.Some(dict)})
	})
}

func (e *SpoolProfiles) Close() error { return e.r.Close() }

// HTTPProfiles posts each profile.
type HTTPProfiles struct {
	*Poster
	res Resource
}

func NewHTTPProfiles(base string, res Resource) *HTTPProfiles {
	return &HTTPProfiles{NewPoster(base), res}
}

func (e *HTTPProfiles) ExportProfile(p d.Profile, dict d.ProfilesDictionary) error {
	return e.Post(ingest.ProfilesPath, d.BuildOtlpProfiles(d.ProfilesData{ResourceProfiles: cb.Some(resourceProfiles(e.res, p)), Dictionary: cb.Some(dict)}))
}
