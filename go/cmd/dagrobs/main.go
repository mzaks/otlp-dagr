//go:build unix

// dagrobs is the Dagr-native telemetry backend (Dagr spec/53). It watches one directory:
//
//	*.dagrshm      apps' metrics regions, polled every -interval into metrics.dagr
//	*.traces.dagr  the spools apps append their spans to, read in place
//
// and answers over HTTP:
//
//	/spans?last=N    the newest N spans, newest first
//	/trace?id=HEX    one trace, newest span first
//	/slow?ms=N       the traces longer than N ms among the newest -window spans
//	/stats           what is stored
//
//	dagrobs -dir /run/otlp -listen 127.0.0.1:4320
//	dagrobs metrics metrics.dagr                          # the last value of every stream
//	dagrobs query -traces x.traces.dagr -proto otlp.pb   # time the queries on both formats
package main

import (
	"encoding/hex"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	mr "otlpgen/metricsregion"
	cg "otlpgen/otlpcommon"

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
	listen := flag.String("listen", "127.0.0.1:4320", "the query address (empty: none)")
	window := flag.Int("window", 100000, "/slow: how many of the newest spans it looks at")
	flag.Parse()

	w, rec, err := spool.ResumeWith(filepath.Join(*dir, "metrics.dagr"), spool.NewHeader(spool.Metrics, "dagrobs"))
	check(err)
	log.Printf("metrics.dagr: %v", rec)
	if *listen != "" {
		s := &server{dir: *dir, window: *window}
		mux := http.NewServeMux()
		mux.HandleFunc("/spans", s.spans)
		mux.HandleFunc("/trace", s.trace)
		mux.HandleFunc("/slow", s.slow)
		mux.HandleFunc("/stats", s.stats)
		go func() { check(http.ListenAndServe(*listen, mux)) }()
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	poll := shmpoll.New(*dir)
	tick := time.NewTicker(*interval)
	points := 0
	read := func() {
		poll.Poll(func(path string, st mr.State) {
			b := regionlog.Batch(st, uint64(time.Now().UnixNano()))
			points += int(b.DataPointCount)
			check(w.AppendMetrics(b))
		})
	}
	for {
		read()
		select {
		case <-tick.C:
		case <-stop:
			read()
			check(w.Close())
			log.Printf("%d metric batches, %d points", w.Appended(), points)
			return
		}
	}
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

// each opens every traces spool in turn; a file that is not one yet is skipped.
func (s *server) each(fn func(service string, q *store.Query) error) error {
	paths, _ := filepath.Glob(filepath.Join(s.dir, "*.traces.dagr"))
	for _, p := range paths {
		m, err := spool.Map(p, spool.Traces)
		if err != nil {
			continue
		}
		q := store.NewQuery(m.Reader)
		q.Validate = true // the file is another process's
		err = fn(m.Header().Producer, q)
		m.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func toJSON(service string, sp store.Span) spanJSON {
	a := sp.Acc
	id, _ := a.TraceID()
	sid, _ := a.SpanID()
	pid, _ := a.ParentSpanID()
	name, _ := a.NameBytes()
	st, _ := a.StartTimeUnixNano()
	en, _ := a.EndTimeUnixNano()
	out := spanJSON{Service: service, Trace: hex.EncodeToString(id), Span: hex.EncodeToString(sid), Parent: hex.EncodeToString(pid),
		Name: string(name), Start: time.Unix(0, int64(st)).UTC(), Micros: float64(en-st) / 1e3}
	for kv := range a.AttributesAll() {
		k, _ := kv.KeyBytes()
		if v, ok := kv.Value(); ok {
			if out.Attrs == nil {
				out.Attrs = map[string]any{}
			}
			switch v.Tag() {
			case cg.AnyValueTagStringValue:
				out.Attrs[string(k)] = string(v.StringValueBytes())
			case cg.AnyValueTagIntValue:
				out.Attrs[string(k)] = v.IntValue()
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

func (s *server) spans(w http.ResponseWriter, r *http.Request) {
	n, err := strconv.Atoi(r.URL.Query().Get("last"))
	if err != nil || n <= 0 || n > 10000 {
		n = 100
	}
	out := []spanJSON{}
	err = s.each(func(svc string, q *store.Query) error {
		return q.LastSpans(n, func(sp store.Span) bool { out = append(out, toJSON(svc, sp)); return true })
	})
	reply(w, out, err)
}

func (s *server) trace(w http.ResponseWriter, r *http.Request) {
	id, err := hex.DecodeString(r.URL.Query().Get("id"))
	if err != nil || len(id) != 16 {
		http.Error(w, "id: 32 hex digits", http.StatusBadRequest)
		return
	}
	out := []spanJSON{}
	err = s.each(func(svc string, q *store.Query) error {
		return q.Scan(func(sp store.Span) bool {
			if t, _ := sp.Acc.TraceID(); string(t) == string(id) {
				out = append(out, toJSON(svc, sp))
			}
			return true
		})
	})
	reply(w, out, err)
}

func (s *server) slow(w http.ResponseWriter, r *http.Request) {
	ms, err := strconv.ParseFloat(r.URL.Query().Get("ms"), 64)
	if err != nil {
		ms = 10
	}
	type slow struct {
		Service, Trace string
		Spans          int
		Millis         float64
	}
	out := []slow{}
	err = s.each(func(svc string, q *store.Query) error {
		sm := store.Sampler{Window: store.Window{MaxSpans: s.window}, Policy: func(t store.Summary) bool {
			if d := float64(t.DurationNanos()) / 1e6; d >= ms {
				out = append(out, slow{svc, hex.EncodeToString(t.ID[:]), t.Spans, d})
			}
			return false
		}}
		_, err := sm.Decide(q, uint64(time.Now().UnixNano()))
		return err
	})
	reply(w, out, err)
}

func (s *server) stats(w http.ResponseWriter, _ *http.Request) {
	type st struct {
		Service              string
		Spans, Batches, Size int
	}
	out := []st{}
	err := s.each(func(svc string, q *store.Query) error {
		n, b, err := q.SpanCount()
		out = append(out, st{svc, n, b, len(q.Reader().Bytes())})
		return err
	})
	reply(w, out, err)
}
