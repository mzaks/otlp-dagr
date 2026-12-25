//go:build unix

package main

import (
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"otlpdagr/pprofbridge"
	"otlpdagr/profilemerge"
	"otlpdagr/spool"
	"otlpdagr/store"
	g "otlpgen/otlpprofiles"
)

// recent calls fn for every profile of the last mins minutes, of one service if asked.
func (s *server) recent(r *http.Request, fn func(store.Profile)) error {
	mins, err := strconv.ParseFloat(r.URL.Query().Get("mins"), 64)
	if err != nil || mins <= 0 {
		mins = 60
	}
	service := r.URL.Query().Get("service")
	from := uint64(time.Now().Add(-time.Duration(mins * float64(time.Minute))).UnixNano())
	paths, _ := filepath.Glob(filepath.Join(s.dir, "*.profiles.dagr"))
	for _, path := range paths {
		m, err := spool.Map(path, spool.Profiles)
		if err != nil {
			continue
		}
		err = store.Profiles(m.Reader, true, func(p store.Profile) bool {
			if p.Received < from {
				return false
			}
			if service == "" || p.Service == service {
				fn(p)
			}
			return true
		})
		m.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *server) profiles(w http.ResponseWriter, r *http.Request) {
	type one struct {
		Service string
		Time    time.Time
		Seconds float64
		Samples int
		Millis  map[string]float64 // of CPU, by stage; "" carries none
	}
	out := []one{}
	err := s.recent(r, func(p store.Profile) {
		m := profilemerge.New()
		m.Add(p.ProfileAccessor, p.Dict)
		at, _ := p.TimeUnixNano()
		dur, _ := p.DurationNano()
		n, _ := p.SamplesLen()
		o := one{p.Service, time.Unix(0, int64(at)).UTC(), float64(dur) / 1e9, n, map[string]float64{}}
		for k, v := range m.Stages() {
			o.Millis[k] = float64(v) / 1e6
		}
		out = append(out, o)
	})
	slices.SortStableFunc(out, func(a, b one) int { return b.Time.Compare(a.Time) })
	reply(w, out, err)
}

func (s *server) merged(w http.ResponseWriter, r *http.Request) *profilemerge.Merger {
	if r.URL.Query().Get("service") == "" {
		http.Error(w, "service: whose profiles", http.StatusBadRequest)
		return nil
	}
	m := profilemerge.New()
	if err := s.recent(r, func(p store.Profile) { m.Add(p.ProfileAccessor, p.Dict) }); err != nil {
		reply(w, nil, err)
		return nil
	}
	if m.Profiles == 0 {
		http.Error(w, "no profiles", http.StatusNotFound)
		return nil
	}
	return m
}

func (s *server) flame(w http.ResponseWriter, r *http.Request) {
	if m := s.merged(w, r); m != nil {
		reply(w, m.Flame(r.URL.Query().Get("stage")), nil)
	}
}

func (s *server) pprof(w http.ResponseWriter, r *http.Request) {
	m := s.merged(w, r)
	if m == nil {
		return
	}
	root, err := g.OpenOtlpProfiles(m.AppendIndexed(nil))
	if err != nil {
		reply(w, nil, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	for rp := range root.ResourceProfilesAll() {
		for sp := range rp.ScopeProfilesAll() {
			for p := range sp.ProfilesAll() {
				pprofbridge.ToPprof(p, pprofbridge.NewDict(root.Dictionary())).Write(w)
			}
		}
	}
}
