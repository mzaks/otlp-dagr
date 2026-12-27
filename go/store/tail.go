package store

import (
	"slices"
	"strconv"

	"otlpdagr/spool"
	g "otlpgen/otlptraces"
)

// Tail runs a tail-sampling policy over spools that keep growing and copies the traces it
// accepts out of them, before a ring's budget drops them (Dagr spec/53 §4.3). Each pass decides
// the traces that ended since the last one and have been quiet for Wait, over all spools
// together, so a trace that crosses services is judged on its whole duration.
//
// A pass reads only the records that came since the last one: what it needs of the older ones is
// a Summary per trace, kept until the trace has been quiet for Reach. The records of a trace it
// keeps are read once more, for the copy. (Reading the whole window again on each pass read
// every span about nine times: §8.6.)
type Tail struct {
	Policy Policy
	Wait   uint64 // nanoseconds a trace must be quiet: more than a producer holds a batch
	Reach  uint64 // how long before the last pass a trace may have begun and still be whole

	// Cut is the end of what has been decided. A restarted backend sets it to the received
	// time of its newest kept record.
	Cut uint64

	f      *Filter
	traces []tailTrace // a free one has no spans
	free   []int
	index  map[[16]byte]int
	seen   map[string]recordMark // by spool: the newest record read
	nrec   int                   // numbers the records of all spools
	fresh  []spool.Batch
	recs   [][]byte
}

// tailTrace is a trace between passes: its summary and when its records were received.
type tailTrace struct {
	Summary
	from, to uint64
	kept     bool
}

// recordMark recognises a record: its place in the file moves when a ring is compacted.
type recordMark struct {
	at   uint64
	size int
	tail [32]byte
}

func markOf(b spool.Batch) (m recordMark) {
	m.at, m.size = b.ReceivedUnixNano, len(b.Record)
	copy(m.tail[:], b.Record[max(0, len(b.Record)-len(m.tail)):])
	return m
}

// TailStats is one pass. Late counts traces that got another span after they were kept; the
// copy stays as it was.
type TailStats struct {
	Traces, Decided, Kept, Spans, Late int
}

// Pass decides and copies: put gets SpanLog record contents, each spool's oldest first,
// stamped with the pass's cut. After an error the same traces are decided again next time; a
// malformed record is reported by the pass that meets it and skipped from then on.
func (t *Tail) Pass(now uint64, qs []*Query, put func(record []byte) error) (st TailStats, err error) {
	cut := now - min(now, t.Wait)
	if t.Cut == 0 {
		t.Cut = cut - min(cut, t.Reach)
	}
	if cut <= t.Cut {
		return st, nil
	}
	if t.f == nil {
		t.f, t.index, t.seen = NewFilter(), map[[16]byte]int{}, map[string]recordMark{}
	}
	since := t.Cut - min(t.Cut, t.Reach)
	for i, q := range qs {
		name := q.Name
		if name == "" {
			name = strconv.Itoa(i) // its place, then
		}
		if e := t.read(q, name, since); err == nil {
			err = e
		}
	}
	if err != nil {
		return st, err
	}

	sampled := map[[16]byte]int{}
	for i := range t.traces {
		s := &t.traces[i]
		if s.Spans == 0 {
			continue
		}
		st.Traces++
		if s.LastNano <= t.Cut || s.LastNano > cut {
			continue // decided by an earlier pass, or still arriving
		}
		if s.kept {
			st.Late++
			continue
		}
		st.Decided++
		if t.Policy(s.summary()) {
			sampled[s.ID] = i
		}
	}
	st.Kept = len(sampled)
	if len(sampled) > 0 {
		for _, q := range qs {
			n, err := t.copy(q, cut, sampled, put)
			if st.Spans += n; err != nil {
				return st, err
			}
		}
		for _, i := range sampled {
			t.traces[i].kept = true
		}
	}
	t.Cut = cut
	since = t.Cut - min(t.Cut, t.Reach)
	for i := range t.traces {
		if s := &t.traces[i]; s.Spans > 0 && s.to < since {
			delete(t.index, s.ID)
			*s = tailTrace{}
			t.free = append(t.free, i)
		}
	}
	return st, nil
}

// summary is the trace's, a missing start taken for its end.
func (t *tailTrace) summary() Summary {
	s := t.Summary
	if s.FirstNano == ^uint64(0) {
		s.FirstNano = s.LastNano
	}
	return s
}

// read folds the records that came since the last pass, oldest first, into the traces.
func (t *Tail) read(q *Query, name string, since uint64) error {
	last, some := t.seen[name]
	t.fresh = t.fresh[:0]
	defer func() { clear(t.fresh) }() // they borrow the spool's bytes
	if err := q.r.Reverse(func(b spool.Batch) bool {
		if b.ReceivedUnixNano < since || some && b.ReceivedUnixNano == last.at && markOf(b) == last {
			return false
		}
		t.fresh = append(t.fresh, b)
		return true
	}); err != nil {
		return err
	}
	var bad error
	for _, b := range slices.Backward(t.fresh) {
		spans, err := q.fill(b.Record)
		t.seen[name] = markOf(b)
		if err != nil {
			bad = err
			continue
		}
		t.nrec++
		for i, a := range spans {
			id, ok := a.TraceID()
			if !ok || len(id) != 16 {
				continue
			}
			s := t.trace([16]byte(id), b.ReceivedUnixNano)
			s.add(Span{Acc: a, Index: i}, t.nrec)
		}
	}
	return bad
}

func (t *Tail) trace(id [16]byte, at uint64) *tailTrace {
	i, ok := t.index[id]
	if !ok {
		if n := len(t.free); n > 0 {
			i, t.free = t.free[n-1], t.free[:n-1]
		} else {
			i, t.traces = len(t.traces), append(t.traces, tailTrace{})
		}
		t.traces[i] = tailTrace{Summary: Summary{ID: id, FirstNano: ^uint64(0)}, from: at, to: at}
		t.index[id] = i
	}
	s := &t.traces[i]
	s.from, s.to = min(s.from, at), max(s.to, at)
	return s
}

// copy hands put the sampled traces' spans in q, a record for each one they were found in.
func (t *Tail) copy(q *Query, cut uint64, sampled map[[16]byte]int, put func([]byte) error) (spans int, err error) {
	from := ^uint64(0)
	for _, i := range sampled {
		from = min(from, t.traces[i].from)
	}
	keep := func(sp g.SpanAccessor) bool {
		id, _ := sp.TraceID()
		if len(id) != 16 {
			return false
		}
		_, ok := sampled[[16]byte(id)]
		return ok
	}
	t.recs = t.recs[:0]
	if err := q.r.Reverse(func(b spool.Batch) bool {
		at := b.ReceivedUnixNano
		if at < from {
			return false
		}
		for _, i := range sampled {
			if s := &t.traces[i]; s.from <= at && at <= s.to {
				if _, err := q.fill(b.Record); err != nil {
					break // read reported it
				}
				if rec, n := t.f.AppendRecord(nil, b.Record, cut, keep); n > 0 {
					t.recs = append(t.recs, rec)
					spans += n
				}
				break
			}
		}
		return true
	}); err != nil {
		return spans, err
	}
	for _, rec := range slices.Backward(t.recs) {
		if err := put(rec); err != nil {
			return spans, err
		}
	}
	return spans, nil
}
