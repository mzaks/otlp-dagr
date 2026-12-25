package store

import (
	"otlpdagr/spool"
	g "otlpgen/otlptraces"
)

// Tail runs a Sampler over spools that keep growing and copies the traces it accepts out of
// them, before a ring's budget drops them (Dagr spec/53 §4.3). Each pass decides the traces
// that ended since the last one and have been quiet for Wait, over all spools together, so a
// trace that crosses services is judged on its whole duration.
type Tail struct {
	Policy Policy
	Wait   uint64 // nanoseconds a trace must be quiet: more than a producer holds a batch
	Reach  uint64 // how long before the last pass a trace may have begun and still be whole

	// Cut is the end of what has been decided. A restarted backend sets it to the received
	// time of its newest kept record.
	Cut uint64

	s    Sampler
	f    *Filter
	kept map[[16]byte]uint64 // recently kept -> the cut it was kept at
	recs [][]byte
}

// TailStats is one pass. Late counts traces that got another span after they were kept; the
// copy stays as it was.
type TailStats struct {
	Traces, Decided, Kept, Spans, Late int
}

// Pass decides and copies: put gets SpanLog record contents, each spool's oldest first,
// stamped with the pass's cut. After an error the same traces are decided again next time.
func (t *Tail) Pass(now uint64, qs []*Query, put func(record []byte) error) (st TailStats, err error) {
	cut := now - min(now, t.Wait)
	if t.Cut == 0 {
		t.Cut = cut - min(cut, t.Reach)
	}
	if cut <= t.Cut {
		return st, nil
	}
	if t.f == nil {
		t.f, t.kept = NewFilter(), map[[16]byte]uint64{}
	}
	since := t.Cut - min(t.Cut, t.Reach)
	t.s.Window = Window{Since: since}
	t.s.Policy = func(s Summary) bool {
		if s.LastNano <= t.Cut || s.LastNano > cut {
			return false // decided by an earlier pass, or still arriving
		}
		if _, again := t.kept[s.ID]; again {
			st.Late++
			return false
		}
		st.Decided++
		return t.Policy(s)
	}
	d, err := t.s.DecideAll(now, qs...)
	if err != nil {
		return st, err
	}
	st.Traces, st.Kept = d.Stats.Traces, len(d.Sampled)
	if len(d.Sampled) > 0 {
		keep := func(sp g.SpanAccessor) bool { id, _ := sp.TraceID(); return d.Contains(id) }
		for _, q := range qs {
			t.recs = t.recs[:0]
			if err := q.Reader().Reverse(func(b spool.Batch) bool {
				if b.ReceivedUnixNano < since {
					return false
				}
				if rec, n := t.f.AppendRecord(nil, b.Record, cut, keep); n > 0 {
					t.recs = append(t.recs, rec)
					st.Spans += n
				}
				return true
			}); err != nil {
				return st, err
			}
			for i := len(t.recs) - 1; i >= 0; i-- {
				if err := put(t.recs[i]); err != nil {
					return st, err
				}
			}
		}
		for i := range d.Sampled {
			t.kept[d.Sampled[i].ID] = cut
		}
	}
	for id, at := range t.kept {
		if at < since {
			delete(t.kept, id)
		}
	}
	t.Cut = cut
	return st, nil
}
