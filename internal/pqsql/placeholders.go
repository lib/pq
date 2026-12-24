package pqsql

import (
	"database/sql/driver"
	"fmt"
	"slices"
	"strconv"

	"github.com/lib/pq/internal/sqlscan"
)

// Rewrite placeholders in the query.
func Rewrite(q string, args []driver.NamedValue, which sqlscan.Config) (string, []driver.NamedValue, error) {
	if which == 0 {
		return q, args, nil
	}

	var (
		out     = make([]byte, 0, len(q))
		style   byte
		outargs = make([]driver.NamedValue, 0, len(args))
		n       = int64(1)
	)
	for t := range sqlscan.Tokenize(q, sqlscan.ConfigPostgreSQL|which) {
		if t.Type == sqlscan.Parameter {
			if style > 0 && t.Text[0] != style {
				return "", nil, fmt.Errorf("pq: mixing %q and %q placeholders", style, t.Text[0])
			}
			style = t.Text[0]
			if style == ':' || style == '@' {
				i := slices.IndexFunc(args, func(a driver.NamedValue) bool { return a.Name == t.Text[1:] })
				if i == -1 {
					// TODO: we ideally want to include the position here;
					// PostgreSQL uses "at column n" for single line queries,
					// and "at position 3:11" for multiline queries.
					//
					// sqlscan currently doesn't expose this, but it probably
					// should (that said, we could keep track of it here if we
					// really wanted to, but I didn't bother).
					return "", nil, fmt.Errorf("pq: there is no parameter %q", t.Text)
				}
				outargs = append(outargs, args[i])
				args = slices.Delete(args, i, i+1)
			}
			out = append(out, '$')
			out = strconv.AppendInt(out, n, 10)
			n++
		} else {
			out = append(out, t.Text...)
		}
	}

	if style == ':' || style == '@' {
		// args should be empty at this point, but append it so it errors out if
		// there are too many. We could just return an error here too, but it's
		// easier to guarantee it's always the same error if we append it.
		return string(out), append(outargs, args...), nil
	}
	return string(out), args, nil
}
