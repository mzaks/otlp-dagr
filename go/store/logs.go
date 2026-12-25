package store

import (
	"otlpdagr/spool"
	"otlpgen/dagr"
	"otlpgen/logrecordlog"
	gc "otlpgen/otlpcommon"
	gl "otlpgen/otlplogs"
)

// Logs calls fn for every log record of a spool, newest first, until fn returns false. res is
// the record's producer, if it named one. validate is for a spool another process wrote.
func Logs(r *spool.Reader, validate bool, fn func(res gc.ResourceAccessor, ok bool, l gl.LogRecordAccessor) bool) (err error) {
	if validate {
		defer func() {
			if recover() != nil {
				err = dagr.ErrMalformed
			}
		}()
	}
	type one struct {
		l  gl.LogRecordAccessor
		rs int
	}
	var all []one
	var rss []gl.ResourceLogsAccessor
	var bad error
	err = r.Reverse(func(b spool.Batch) bool {
		all, rss = all[:0], rss[:0]
		rec := b.Record[:len(b.Record):len(b.Record)]
		for rs := range logrecordlog.NewBatchAccessor(rec, 0).ResourceLogsAll() {
			if validate {
				if bad = gl.ValidateResourceLogs(rs); bad != nil {
					return false
				}
			}
			for ss := range rs.ScopeLogsAll() {
				for l := range ss.LogRecordsAll() {
					all = append(all, one{l, len(rss)})
				}
			}
			rss = append(rss, rs)
		}
		for i := len(all) - 1; i >= 0; i-- {
			res, ok := rss[all[i].rs].Resource()
			if !fn(res, ok, all[i].l) {
				return false
			}
		}
		return true
	})
	if bad != nil {
		return bad
	}
	return err
}

// ServiceName is a resource's service.name, or "".
func ServiceName(res gc.ResourceAccessor, ok bool) string {
	if !ok {
		return ""
	}
	for kv := range res.AttributesAll() {
		if k, _ := kv.KeyBytes(); string(k) == "service.name" {
			if v, ok := kv.Value(); ok && v.Tag() == gc.AnyValueTagStringValue {
				return string(v.StringValueBytes())
			}
		}
	}
	return ""
}
