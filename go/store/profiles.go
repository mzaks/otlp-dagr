package store

import (
	"otlpdagr/pprofbridge"
	"otlpdagr/spool"
	"otlpgen/dagr"
	gc "otlpgen/otlpcommon"
	gp "otlpgen/otlpprofiles"
	"otlpgen/profilelog"
)

// Profile is one profile of a spool, readable until its reader is closed.
type Profile struct {
	gp.ProfileAccessor
	Dict     *pprofbridge.Dict
	Service  string
	Received uint64
}

// Profiles calls fn for every profile of a spool, the newest batch first, until fn returns
// false. validate is for a spool another process wrote; the dictionary's indices are not
// checked by it, and Dict's readers do not need them to be.
func Profiles(r *spool.Reader, validate bool, fn func(Profile) bool) (err error) {
	if validate {
		defer func() {
			if recover() != nil {
				err = dagr.ErrMalformed
			}
		}()
	}
	var bad error
	err = r.Reverse(func(b spool.Batch) bool {
		a := profilelog.NewBatchAccessor(b.Record[:len(b.Record):len(b.Record)], 0)
		da, ok := a.Dictionary()
		if !ok {
			return true
		}
		if validate {
			if bad = gp.ValidateProfilesDictionary(da); bad != nil {
				return false
			}
			for rp := range a.ResourceProfilesAll() {
				if bad = gp.ValidateResourceProfiles(rp); bad != nil {
					return false
				}
			}
		}
		dict := pprofbridge.NewDict(da, true)
		for rp := range a.ResourceProfilesAll() {
			res, ok := rp.Resource()
			name := ServiceName(gc.ResourceAccessor(res), ok)
			for sp := range rp.ScopeProfilesAll() {
				for p := range sp.ProfilesAll() {
					if !fn(Profile{p, dict, name, b.ReceivedUnixNano}) {
						return false
					}
				}
			}
		}
		return true
	})
	if bad != nil {
		return bad
	}
	return err
}
