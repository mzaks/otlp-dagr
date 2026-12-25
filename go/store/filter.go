package store

import (
	cb "otlpdagr/commonbridge"
	"otlpgen/dagr"
	g "otlpgen/otlptraces"
	"otlpgen/spanlog"
)

// Filter copies the spans keep accepts out of a SpanLog record into a new record's content,
// under their own resources and scopes. Spans are copied as the bytes they are: a packed node
// is relocatable, so nothing is decoded or encoded. n is how many were kept; with none, dst is
// returned as it came. The record must be valid (this process wrote it, or Query.Validate).
type Filter struct {
	b     *dagr.Builder
	spans []g.SpanAccessor
	scps  []filterScope
	rss   []filterResource
}

type filterScope struct {
	acc    g.ScopeSpansAccessor
	lo, hi int // its spans
}

type filterResource struct {
	acc    g.ResourceSpansAccessor
	lo, hi int // its scopes
}

func NewFilter() *Filter { return &Filter{b: dagr.NewBuilder(0)} }

func (f *Filter) AppendRecord(dst, record []byte, received uint64, keep func(g.SpanAccessor) bool) (out []byte, n int) {
	f.spans, f.scps, f.rss = f.spans[:0], f.scps[:0], f.rss[:0]
	for rs := range spanlog.NewBatchAccessor(record, 0).ResourceSpansAll() {
		r := filterResource{acc: rs, lo: len(f.scps)}
		for ss := range rs.ScopeSpansAll() {
			s := filterScope{acc: ss, lo: len(f.spans)}
			for sp := range ss.SpansAll() {
				if keep(sp) {
					f.spans = append(f.spans, sp)
				}
			}
			if s.hi = len(f.spans); s.hi > s.lo {
				f.scps = append(f.scps, s)
			}
		}
		if r.hi = len(f.scps); r.hi > r.lo {
			f.rss = append(f.rss, r)
		}
	}
	if len(f.spans) == 0 {
		return dst, 0
	}
	f.b.Reset()
	buf, i := f.b.Take()
	before := len(buf) - i
	buf, i = cb.PutArray(buf, i, len(f.rss), func(k int, buf []byte, i int) ([]byte, int) {
		r := &f.rss[k]
		url, _ := r.acc.SchemaURL()
		return cb.PutLevel(buf, i, url, r.hi-r.lo, func(k int, buf []byte, i int) ([]byte, int) {
			s := &f.scps[r.lo+k]
			url, _ := s.acc.SchemaURL()
			return cb.PutLevel(buf, i, url, s.hi-s.lo, func(k int, buf []byte, i int) ([]byte, int) {
				a := f.spans[s.lo+k]
				return putNode(buf, i, a.BufferBytes(), a.BufferPos(), true)
			}, func(buf []byte, i int) ([]byte, int) {
				a, ok := s.acc.Scope()
				return putNode(buf, i, a.BufferBytes(), a.BufferPos(), ok)
			})
		}, func(buf []byte, i int) ([]byte, int) {
			a, ok := r.acc.Resource()
			return putNode(buf, i, a.BufferBytes(), a.BufferPos(), ok)
		})
	})
	buf, i = dagr.PutLEBAt(buf, i, 5)
	buf, i = cb.PutRecordEnvelope(buf, i, before, received, uint32(len(f.spans)))
	f.b.Put(buf, i)
	return f.b.AppendTo(dst), len(f.spans)
}

// putNode copies the packed node at pos; an absent one is written empty.
func putNode(buf []byte, i int, src []byte, pos int, ok bool) ([]byte, int) {
	if !ok {
		return dagr.PutLEBAt(buf, i, 0)
	}
	node := src[pos:dagr.SkipBlob(src, pos)]
	if i < len(node) {
		buf, i = dagr.GrowBack(buf, i, len(node))
	}
	i -= len(node)
	copy(buf[i:], node)
	return buf, i
}
