//go:build unix

// dagrobs is the Dagr-native telemetry backend (Dagr spec/53). It watches one directory:
//
//	*.dagrshm      apps' metrics regions, polled every -interval into metrics.dagr
//	*.traces.dagr  the spools apps append their spans to, read in place
//	*.logs.dagr    and their logs
//	*.profiles.dagr and their CPU profiles
//
// An app on another machine posts its batches instead (package ingest): /v1/traces, /v1/logs,
// /v1/metrics and /v1development/profiles append to received.{traces,logs,metrics,profiles}.dagr. Spools are rings: past -budget the
// oldest batches go. The traces worth keeping (an error, slower than -keep-slow from the first
// service to the last, one in -keep-share) are copied to kept.traces.dagr first.
//
// Queries:
//
//	/spans?last=N            the newest N spans, newest first
//	/trace?id=HEX            one trace across every service, in order of time
//	/slow?ms=N               the traces longer than N ms among the newest -window spans
//	/logs?last=N[&trace=HEX] the newest N logs, of one trace if asked
//	/profiles?mins=N         the CPU profiles of the last N minutes, with the time each stage took
//	/flame?service=S&mins=N[&stage=T]  their flame graph, merged, of one stage if asked
//	/pprof?service=S&mins=N  the same merged, for go tool pprof
//	/stats                   what is stored
//	/spool?file=F&last=N     the bytes of a spool's tail, for a reader that decodes them itself
//	/                        a page over all of these; it reads the spools' own bytes
//
// There is no login: listen on localhost, or on a network where every sender is trusted.
//
//	dagrobs -dir /run/otlp -listen 127.0.0.1:4320
//	dagrobs metrics metrics.dagr                          # the last value of every stream
//	dagrobs query -traces x.traces.dagr -proto otlp.pb   # time the queries on both formats
package main

import (
	"cmp"
	"encoding/hex"
	"encoding/json"
	"flag"
	"iter"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"time"

	mr "otlpgen/metricsregion"
	cg "otlpgen/otlpcommon"
	gl "otlpgen/otlplogs"

	"otlpdagr/ingest"
	"otlpdagr/regionlog"
	"otlpdagr/shmpoll"
	"otlpdagr/spool"
	"otlpdagr/store"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "query" {
		queryBench(os.Args[2:])
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "metrics" {
		lastMetrics(os.Args[2])
		return
	}
	dir := flag.String("dir", ".", "the directory the apps share with this backend")
	interval := flag.Duration("interval", time.Second, "how often the metrics regions are read")
	listen := flag.String("listen", "127.0.0.1:4320", "the address for queries and posts (empty: none)")
	window := flag.Int("window", 100000, "/slow: how many of the newest spans it looks at")
	budget := flag.Int64("budget", 256, "MB each spool this backend writes may take")
	keepEvery := flag.Duration("keep-every", 10*time.Second, "how often traces are picked to keep (0: never)")
	keepSlow := flag.Duration("keep-slow", 100*time.Millisecond, "keep a trace that took longer")
	keepShare := flag.Uint64("keep-share", 1000, "keep one trace in this many, whatever it did (0: none)")
	keepWait := flag.Duration("keep-wait", 5*time.Second, "how long a trace must be quiet before it is judged")
	flag.Parse()

	ring := func(name string, sig spool.Signal) *store.Ring {
		r, rec, err := store.OpenRingWith(filepath.Join(*dir, name), spool.NewHeader(sig, "dagrobs"),
			store.RingOptions{MaxBytes: *budget << 20, KeepBytes: *budget << 19, Retry: time.Second})
		check(err)
		log.Printf("%s: %v", name, rec)
		return r
	}
	metrics := ring("metrics.dagr", spool.Metrics)
	var in []*ingest.Handler
	if *listen != "" {
		s := &server{dir: *dir, window: *window}
		mux := http.NewServeMux()
		mux.HandleFunc("/spans", s.spans)
		mux.HandleFunc("/trace", s.trace)
		mux.HandleFunc("/slow", s.slow)
		mux.HandleFunc("/logs", s.logs)
		mux.HandleFunc("/profiles", s.profiles)
		mux.HandleFunc("/flame", s.flame)
		mux.HandleFunc("/pprof", s.pprof)
		mux.HandleFunc("/stats", s.stats)
		mux.HandleFunc("/spool", s.chunk)
		mux.Handle("/", page())
		for _, h := range []struct {
			path, name string
			sig        spool.Signal
		}{{ingest.TracesPath, receivedTraces, spool.Traces}, {ingest.LogsPath, "received.logs.dagr", spool.Logs},
			{ingest.MetricsPath, "received.metrics.dagr", spool.Metrics}, {ingest.ProfilesPath, "received.profiles.dagr", spool.Profiles}} {
			ih := &ingest.Handler{Signal: h.sig, Ring: ring(h.name, h.sig)}
			in = append(in, ih)
			mux.Handle(h.path, ih)
		}
		go func() {
			check((&http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: time.Minute}).ListenAndServe())
		}()
	}
	var kept *store.Ring
	tail := &store.Tail{Wait: uint64(*keepWait), Reach: uint64(30 * time.Second),
		Policy: store.SampleAny(store.SampleErrors, store.SampleSlowerThan(uint64(*keepSlow)), store.SampleShare(*keepShare))}
	var total store.TailStats
	pick := func(now time.Time) {
		err := withSpools(*dir, func(qs []*store.Query) error {
			st, err := tail.Pass(uint64(now.UnixNano()), qs, kept.Append)
			total.Decided, total.Kept, total.Spans, total.Late = total.Decided+st.Decided, total.Kept+st.Kept, total.Spans+st.Spans, total.Late+st.Late
			return err
		})
		if err != nil {
			log.Printf("keeping traces: %v", err)
		}
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	quit, picked := make(chan struct{}), make(chan struct{})
	if *keepEvery > 0 {
		kept = ring(keptTraces, spool.Traces)
		tail.Cut = newest(filepath.Join(*dir, keptTraces))
		go func() {
			defer close(picked)
			t := time.NewTicker(*keepEvery)
			for {
				select {
				case now := <-t.C:
					pick(now)
				case <-quit:
					pick(time.Now())
					return
				}
			}
		}()
	} else {
		close(picked)
	}
	poll := shmpoll.New(*dir)
	tick := time.NewTicker(*interval)
	batches, points, failed := 0, 0, 0
	read := func() {
		poll.Poll(func(path string, st mr.State) {
			b := regionlog.Batch(st, uint64(time.Now().UnixNano()))
			if err := metrics.AppendWith(func(w *spool.Writer) error { return w.AppendMetrics(b) }); err != nil {
				if failed++; failed == 1 {
					log.Printf("metrics.dagr: %v", err) // a full disk: the ring goes on when there is room
				}
				return
			}
			batches++
			points += int(b.DataPointCount)
		})
	}
	for {
		read()
		select {
		case <-tick.C:
		case <-stop:
			read()
			close(quit)
			<-picked
			check(metrics.Close())
			log.Printf("%d metric batches, %d points, %d failed", batches, points, failed)
			for _, h := range in {
				log.Printf("%v received: %d requests, %d items, %d refused, %d not stored", h.Signal, h.Requests.Load(), h.Items.Load(), h.Refused.Load(), h.Failed.Load())
			}
			if kept != nil {
				check(kept.Close())
				log.Printf("traces: %d judged, %d kept with %d spans, %d got spans later", total.Decided, total.Kept, total.Spans, total.Late)
			}
			return
		}
	}
}

const (
	receivedTraces = "received.traces.dagr"
	keptTraces     = "kept.traces.dagr"
)

// newest is the received time of a traces spool's last batch, 0 when it has none.
func newest(path string) (at uint64) {
	m, err := spool.Map(path, spool.Traces)
	if err != nil {
		return 0
	}
	defer m.Close()
	m.Reverse(func(b spool.Batch) bool { at = b.ReceivedUnixNano; return false })
	return at
}

// withSpools opens every producer's traces spool at once; one that is not a spool yet is skipped.
func withSpools(dir string, fn func([]*store.Query) error) error {
	paths, _ := filepath.Glob(filepath.Join(dir, "*.traces.dagr"))
	var qs []*store.Query
	for _, p := range paths {
		if filepath.Base(p) == keptTraces {
			continue
		}
		m, err := spool.Map(p, spool.Traces)
		if err != nil {
			continue
		}
		defer m.Close()
		q := store.NewQuery(m.Reader)
		q.Name = p
		q.Validate = true // the file is another process's
		qs = append(qs, q)
	}
	return fn(qs)
}

type server struct {
	dir    string
	window int
}

type spanJSON struct {
	Service, Trace, Span, Parent, Name string
	Start                              time.Time
	Micros                             float64
	Attrs                              map[string]any `json:",omitempty"`
}

// each visits the producers' spools in turn.
func (s *server) each(fn func(q *store.Query) error) error {
	return withSpools(s.dir, func(qs []*store.Query) error {
		for _, q := range qs {
			if err := fn(q); err != nil {
				return err
			}
		}
		return nil
	})
}

func toJSON(q *store.Query, sp store.Span) spanJSON {
	service := store.ServiceName(q.Resource(sp))
	a := sp.Acc
	id, _ := a.TraceID()
	sid, _ := a.SpanID()
	pid, _ := a.ParentSpanID()
	name, _ := a.NameBytes()
	st, _ := a.StartTimeUnixNano()
	en, _ := a.EndTimeUnixNano()
	out := spanJSON{Service: service, Trace: hex.EncodeToString(id), Span: hex.EncodeToString(sid), Parent: hex.EncodeToString(pid),
		Name: string(name), Start: time.Unix(0, int64(st)).UTC(), Micros: float64(en-st) / 1e3}
	out.Attrs = attrs(a.AttributesAll())
	return out
}

func attrs(all iter.Seq[cg.KeyValueAccessor]) (out map[string]any) {
	for kv := range all {
		k, _ := kv.KeyBytes()
		if v, ok := kv.Value(); ok {
			if out == nil {
				out = map[string]any{}
			}
			switch v.Tag() {
			case cg.AnyValueTagStringValue:
				out[string(k)] = string(v.StringValueBytes())
			case cg.AnyValueTagIntValue:
				out[string(k)] = v.IntValue()
			}
		}
	}
	return out
}

func reply(w http.ResponseWriter, v any, err error) {
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func count(r *http.Request) int {
	n, err := strconv.Atoi(r.URL.Query().Get("last"))
	if err != nil || n <= 0 || n > 10000 {
		return 100
	}
	return n
}

func (s *server) spans(w http.ResponseWriter, r *http.Request) {
	n := count(r)
	out := []spanJSON{}
	err := s.each(func(q *store.Query) error {
		return q.LastSpans(n, func(sp store.Span) bool { out = append(out, toJSON(q, sp)); return true })
	})
	slices.SortStableFunc(out, func(a, b spanJSON) int { return b.Start.Compare(a.Start) })
	reply(w, out[:min(n, len(out))], err)
}

func (s *server) trace(w http.ResponseWriter, r *http.Request) {
	id, err := hex.DecodeString(r.URL.Query().Get("id"))
	if err != nil || len(id) != 16 {
		http.Error(w, "id: 32 hex digits", http.StatusBadRequest)
		return
	}
	out := []spanJSON{}
	find := func(q *store.Query) error {
		return q.Scan(func(sp store.Span) bool {
			if t, _ := sp.Acc.TraceID(); string(t) == string(id) {
				out = append(out, toJSON(q, sp))
			}
			return true
		})
	}
	err = s.each(find)
	if err == nil && len(out) == 0 { // gone from the rings: was it kept?
		if m, merr := spool.Map(filepath.Join(s.dir, keptTraces), spool.Traces); merr == nil {
			err = find(store.NewQuery(m.Reader))
			m.Close()
		}
	}
	slices.SortStableFunc(out, func(a, b spanJSON) int { return a.Start.Compare(b.Start) })
	reply(w, out, err)
}

func (s *server) slow(w http.ResponseWriter, r *http.Request) {
	ms, err := strconv.ParseFloat(r.URL.Query().Get("ms"), 64)
	if err != nil {
		ms = 10
	}
	type slow struct {
		Trace  string
		Spans  int
		Millis float64
		Errors int
	}
	out := []slow{}
	err = withSpools(s.dir, func(qs []*store.Query) error {
		sm := store.Sampler{Window: store.Window{MaxSpans: s.window}, Policy: func(t store.Summary) bool {
			if d := float64(t.DurationNanos()) / 1e6; d >= ms {
				out = append(out, slow{hex.EncodeToString(t.ID[:]), t.Spans, d, t.ErrorSpans})
			}
			return false
		}}
		_, err := sm.DecideAll(uint64(time.Now().UnixNano()), qs...)
		return err
	})
	slices.SortFunc(out, func(a, b slow) int { return cmp.Compare(b.Millis, a.Millis) })
	reply(w, out, err)
}

type logJSON struct {
	Service  string
	Time     time.Time
	Severity int
	Event    string
	Body     string         `json:",omitempty"`
	Trace    string         `json:",omitempty"`
	Attrs    map[string]any `json:",omitempty"`
}

func (s *server) logs(w http.ResponseWriter, r *http.Request) {
	n := count(r)
	var trace []byte
	if h := r.URL.Query().Get("trace"); h != "" {
		var err error
		if trace, err = hex.DecodeString(h); err != nil || len(trace) != 16 {
			http.Error(w, "trace: 32 hex digits", http.StatusBadRequest)
			return
		}
	}
	out := []logJSON{}
	paths, _ := filepath.Glob(filepath.Join(s.dir, "*.logs.dagr"))
	for _, p := range paths {
		m, err := spool.Map(p, spool.Logs)
		if err != nil {
			continue
		}
		k := 0
		err = store.Logs(m.Reader, true, func(res cg.ResourceAccessor, ok bool, l gl.LogRecordAccessor) bool {
			id, _ := l.TraceID()
			if trace != nil && string(id) != string(trace) {
				return true
			}
			at, _ := l.TimeUnixNano()
			sev, _ := l.SeverityNumber()
			ev, _ := l.EventNameBytes()
			j := logJSON{Service: store.ServiceName(res, ok), Time: time.Unix(0, int64(at)).UTC(), Severity: int(sev), Event: string(ev),
				Trace: hex.EncodeToString(id), Attrs: attrs(l.AttributesAll())}
			if b, ok := l.Body(); ok && b.Tag() == cg.AnyValueTagStringValue {
				j.Body = string(b.StringValueBytes())
			}
			out = append(out, j)
			k++
			return k < n
		})
		m.Close()
		if err != nil {
			reply(w, nil, err)
			return
		}
	}
	slices.SortStableFunc(out, func(a, b logJSON) int { return b.Time.Compare(a.Time) })
	reply(w, out[:min(n, len(out))], nil)
}

func (s *server) stats(w http.ResponseWriter, _ *http.Request) {
	type st struct {
		File                 string
		Items, Batches, Size int
	}
	out := []st{}
	paths, _ := filepath.Glob(filepath.Join(s.dir, "*.dagr"))
	for _, p := range paths {
		h, err := spool.ReadHeaderFile(p)
		if err != nil {
			continue
		}
		m, err := spool.Map(p, h.Signal)
		if err != nil {
			continue
		}
		x := st{File: filepath.Base(p), Size: len(m.Bytes())}
		m.Reverse(func(b spool.Batch) bool { x.Items += int(b.Count); x.Batches++; return true })
		m.Close()
		out = append(out, x)
	}
	reply(w, out, nil)
}
