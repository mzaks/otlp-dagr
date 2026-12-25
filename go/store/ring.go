package store

import (
	"fmt"
	"os"
	"time"

	"otlpdagr/spool"
)

// Ring is a crash/debug ring: a spool that keeps the newest records and drops the rest,
// so "the last N spans before the error" is always available and the file never grows
// without bound (spec/38 §6.3).
//
// Retention is done by COMPACTION, not by rotation into segments, and the doubly-linked
// span is what makes that affordable. Deciding what to keep is a walk backwards from EOF
// that stops as soon as the budget is met: the records to drop are never read, never
// parsed, and never even stepped over. A spool with a 4 MB budget sitting at 400 MB
// costs 4 MB of reading to compact, not 400.
//
// The alternative — segment files with a directory of them — buys nothing here. It
// exists in log systems because their readers cannot start from the end.
//
// A failed append (a full disk) may leave part of a record behind, and anything written
// after it would be unreadable. The ring then closes the spool and, on an append at least
// Retry later, reopens it, which cuts the torn tail off.
type Ring struct {
	path  string
	hdr   spool.Header
	opt   RingOptions
	w     *spool.Writer // nil after a failure, until the spool is reopened
	err   error         // the last failure
	retry time.Time     // no reopening, and no further compaction, before this

	compactions int
	dropped     int64
	lastWalked  int // records the last compaction had to look at
}

// RingOptions bounds what the ring keeps. Both limits apply; whichever binds first wins.
// A zero limit is no limit, and a Ring with neither set is just an append-only spool.
type RingOptions struct {
	// MaxBytes is the spool size that triggers compaction, and roughly the size it is
	// compacted back to — "roughly" because compaction keeps whole records, so the
	// result is the largest set of newest records that fits.
	MaxBytes int64

	// KeepBytes is the size compaction goes back to; 0 means MaxBytes. A ring that is
	// written to forever wants it well below MaxBytes (half, say): compacting back to
	// the trigger itself makes every following append compact again.
	KeepBytes int64

	// Retry is how long a failed spool is left alone (recovering it reads the file).
	Retry time.Duration

	// MaxBatches caps the number of records kept.
	MaxBatches int

	// Sync fsyncs after every append.
	Sync bool
}

// OpenRing opens or creates the traces ring at path, recovering a torn tail if the last
// process was killed mid-write.
func OpenRing(path string, opt RingOptions) (*Ring, spool.Recovery, error) {
	return OpenRingWith(path, spool.NewHeader(spool.Traces, ""), opt)
}

// OpenRingWith is OpenRing for any signal; a new spool is created under h.
func OpenRingWith(path string, h spool.Header, opt RingOptions) (*Ring, spool.Recovery, error) {
	r := &Ring{path: path, hdr: h, opt: opt}
	rec, err := r.open()
	if err != nil {
		return nil, rec, err
	}
	return r, rec, nil
}

func (r *Ring) open() (spool.Recovery, error) {
	w, rec, err := spool.ResumeWith(r.path, r.hdr)
	if err != nil {
		return rec, err
	}
	r.w = w
	return rec, nil
}

// Append adds one batch — a record's content, as pdatabridge.StreamBuilder's AppendRecord
// builds it — and compacts if the ring is over budget.
func (r *Ring) Append(record []byte) error {
	return r.AppendWith(func(w *spool.Writer) error { return w.AppendRecord(record) })
}

// AppendWith is Append for a batch written from values: fn writes exactly one record.
func (r *Ring) AppendWith(fn func(*spool.Writer) error) error {
	if r.w == nil {
		if time.Now().Before(r.retry) {
			return r.err
		}
		if _, err := r.open(); err != nil {
			return r.fail(err)
		}
	}
	if err := fn(r.w); err != nil {
		return r.fail(err)
	}
	if r.opt.Sync {
		if err := r.w.Sync(); err != nil {
			return r.fail(err)
		}
	}
	return r.compactIfNeeded()
}

// fail closes the spool until Append may reopen it.
func (r *Ring) fail(err error) error {
	if r.w != nil {
		r.w.Close()
	}
	r.w, r.err, r.retry = nil, err, time.Now().Add(r.opt.Retry)
	return err
}

// Err is the last failure, or nil.
func (r *Ring) Err() error { return r.err }

func (r *Ring) Close() error {
	if r.w == nil {
		return r.err
	}
	return r.w.Close()
}

// Compactions and Dropped report what retention has actually done.
func (r *Ring) Compactions() int { return r.compactions }
func (r *Ring) Dropped() int64   { return r.dropped }

// LastWalked is how many records the last compaction had to look at. It should be the
// kept set plus the one record that broke the budget — never the whole spool. This is
// the number that says the doubly-linked span is earning its keep.
func (r *Ring) LastWalked() int { return r.lastWalked }

func (r *Ring) overBudget(size int64, records int) bool {
	if r.opt.MaxBytes > 0 && size > r.opt.MaxBytes {
		return true
	}
	return r.opt.MaxBatches > 0 && records > r.opt.MaxBatches
}

func (r *Ring) compactIfNeeded() error {
	st, err := os.Stat(r.path)
	if err != nil {
		return err
	}
	if r.opt.MaxBytes > 0 && st.Size() > r.opt.MaxBytes {
		if time.Now().Before(r.retry) {
			return nil // the last compaction failed a moment ago; the batch itself is stored
		}
		// the batch is stored either way: a compaction that fails (no room for the copy)
		// is remembered in Err and tried again later
		if err := r.Compact(); err != nil {
			r.fail(err)
			if _, err := r.open(); err != nil { // nothing is wrong with the spool itself
				r.fail(err)
			}
		}
		return nil
	}
	if r.opt.MaxBatches <= 0 {
		return nil
	}
	// Counting records needs the reverse walk, but only as far as the cap plus one —
	// the moment one more record than the budget has been seen, the answer is known.
	rd, err := spool.Open(r.path, r.hdr.Signal)
	if err != nil {
		return err
	}
	seen := 0
	if err := rd.Reverse(func(spool.Batch) bool {
		seen++
		return seen <= r.opt.MaxBatches
	}); err != nil {
		return err
	}
	if seen > r.opt.MaxBatches {
		return r.Compact()
	}
	return nil
}

// Compact rewrites the ring keeping only the newest records that fit the budget.
//
// The kept set is chosen by walking backwards until a limit binds, so the dropped
// prefix is never touched. Writing them back out has to go forward — a stream is built
// oldest-first — so the kept records are collected, reversed, and appended to a fresh
// spool which then replaces the old one by rename.
func (r *Ring) Compact() error {
	if err := r.w.Close(); err != nil {
		return err
	}
	rd, done, err := openMapped(r.path, r.hdr.Signal)
	if err != nil {
		return err
	}
	defer done()
	maxBytes := r.opt.MaxBytes
	if k := r.opt.KeepBytes; k > 0 && (maxBytes <= 0 || k < maxBytes) {
		maxBytes = k
	}
	before := int64(len(rd.Bytes()))

	var keep [][]byte // whole records, copied verbatim — nothing is decoded
	var bytes int64
	walked := 0
	if err := rd.Reverse(func(b spool.Batch) bool {
		walked++
		size := int64(b.Range.End - b.Range.Start)
		if maxBytes > 0 && bytes+size > maxBytes && len(keep) > 0 {
			return false
		}
		if r.opt.MaxBatches > 0 && len(keep) >= r.opt.MaxBatches {
			return false
		}
		keep = append(keep, b.Record)
		bytes += size
		return true
	}); err != nil {
		return err
	}
	r.lastWalked = walked

	tmp := r.path + ".compact"
	// The compacted file is the same spool: it keeps the header it was created with.
	w, err := spool.CreateWith(tmp, r.w.Header())
	if err != nil {
		return err
	}
	for i := len(keep) - 1; i >= 0; i-- {
		if err := w.AppendRecord(keep[i]); err != nil {
			w.Close()
			os.Remove(tmp)
			return err
		}
	}
	if err := w.Sync(); err != nil {
		w.Close()
		os.Remove(tmp)
		return err
	}
	if err := w.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, r.path); err != nil {
		os.Remove(tmp)
		return err
	}

	st, err := os.Stat(r.path)
	if err != nil {
		return err
	}
	r.compactions++
	r.dropped += before - st.Size()

	// Reopen for appending. The spool on disk is already framed, so this is the same
	// resume path a restart takes.
	nw, _, err := spool.ResumeWith(r.path, r.hdr)
	if err != nil {
		return err
	}
	r.w = nw
	return nil
}

func (r *Ring) String() string {
	return fmt.Sprintf("ring %s (max %d B / %d batches, %d compactions, %d B dropped)",
		r.path, r.opt.MaxBytes, r.opt.MaxBatches, r.compactions, r.dropped)
}
