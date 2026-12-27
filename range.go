package pq

import (
	"bytes"
	"database/sql/driver"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"time"

	"github.com/lib/pq/internal/pqtime"
	"github.com/lib/pq/internal/pqutil"
)

// Range represents a PostgreSQL range type such as int4range, tsrange, etc.
//
// T must be a pointer value to represent infinite (unbounded) values such as
// [5,].
type Range[T any] struct {
	Valid          bool
	Lower, Upper   T
	LowerInclusive bool // Inclusive lower range with [
	UpperInclusive bool // Inclusive upper range with ]
}

func (r *Range[T]) Scan(src any) error {
	switch src := src.(type) {
	case []byte:
		return r.scan(src)
	case string:
		return r.scan([]byte(src))
	default:
		return fmt.Errorf("pq: cannot convert %T to Range", src)
	}
}

func (r *Range[T]) scan(src []byte) error {
	r.Valid = !bytes.Equal(src, []byte("empty"))
	if !r.Valid {
		return nil
	}
	if len(src) < 3 { // [,] is the smallest range
		return fmt.Errorf(`pq: malformed range: %q`, string(src))
	}
	if src[0] != '[' && src[0] != '(' {
		return fmt.Errorf(`pq: malformed range: missing left parenthesis or bracket in %q`, src)
	}
	if src[len(src)-1] != ']' && src[len(src)-1] != ')' {
		return fmt.Errorf(`pq: malformed range: missing right parenthesis or bracket in %q`, src)
	}
	r.LowerInclusive, r.UpperInclusive = src[0] == '[', src[len(src)-1] == ']'

	l, u, ok := bytes.Cut(src[1:len(src)-1], []byte(","))
	if !ok {
		return fmt.Errorf(`pq: malformed range: missing comma in %q`, src)
	}

	if len(l) >= 2 && l[0] == '"' && l[len(l)-1] == '"' {
		l = l[1 : len(l)-1]
	}
	if len(u) >= 2 && u[0] == '"' && u[len(u)-1] == '"' {
		u = u[1 : len(u)-1]
	}

	var zero T
	if len(l) == 0 || len(u) == 0 {
		if reflect.TypeOf(zero).Kind() != reflect.Pointer {
			return errors.New("pq: type must be pointer to scan infinite (unbounded) values")
		}
	}

	if len(l) == 0 {
		r.Lower = zero
	} else if err := r.scanLower(l); err != nil {
		return fmt.Errorf("pq: malformed range lower value: %w", err)
	}
	if len(u) == 0 {
		r.Upper = zero
	} else if err := r.scanUpper(u); err != nil {
		return fmt.Errorf("pq: malformed range upper value: %w", err)
	}
	return nil
}

func (r *Range[T]) scanLower(src []byte) error {
	switch d := any(r.Lower).(type) {
	default:
		return pqutil.ConvertAssign(&r.Lower, string(src))
	case time.Time:
		t, err := pqtime.Parse(nil, string(src))
		if err != nil {
			return err
		}
		*(any(&r.Lower).(*time.Time)) = t
		return nil
	case *time.Time:
		t, err := pqtime.Parse(nil, string(src))
		if err != nil {
			return err
		}
		if d == nil {
			*(any(&r.Lower).(**time.Time)) = &t
		} else {
			*d = t
		}
		return nil
	}
}

func (r *Range[T]) scanUpper(src []byte) error {
	switch d := any(r.Upper).(type) {
	default:
		return pqutil.ConvertAssign(&r.Upper, string(src))
	case time.Time:
		t, err := pqtime.Parse(nil, string(src))
		if err != nil {
			return err
		}
		*(any(&r.Upper).(*time.Time)) = t
		return nil
	case *time.Time:
		t, err := pqtime.Parse(nil, string(src))
		if err != nil {
			return err
		}
		if d == nil {
			*(any(&r.Upper).(**time.Time)) = &t
		} else {
			*d = t
		}
		return nil
	}
}

func (r Range[T]) Value() (driver.Value, error) {
	buf, err := r.value(make([]byte, 0, 6))
	return string(buf), err
}

func (r Range[T]) value(buf []byte) ([]byte, error) {
	if !r.Valid {
		return append(buf, "empty"...), nil
	}

	if r.LowerInclusive {
		buf = append(buf, '[')
	} else {
		buf = append(buf, '(')
	}
	buf, err := rangeValue(buf, r.Lower)
	if err != nil {
		return buf, err
	}
	buf = append(buf, ',')
	buf, err = rangeValue(buf, r.Upper)
	if err != nil {
		return buf, err
	}
	if r.UpperInclusive {
		buf = append(buf, ']')
	} else {
		buf = append(buf, ')')
	}
	return buf, nil
}

func rangeValue(buf []byte, src any) ([]byte, error) {
	switch s := src.(type) {
	case *int:
		return valueBoundInt(buf, s), nil
	case *int8:
		return valueBoundInt(buf, s), nil
	case *int16:
		return valueBoundInt(buf, s), nil
	case *int32:
		return valueBoundInt(buf, s), nil
	case *int64:
		return valueBoundInt(buf, s), nil
	case *uint:
		return valueBoundUint(buf, s), nil
	case *uint8:
		return valueBoundUint(buf, s), nil
	case *uint16:
		return valueBoundUint(buf, s), nil
	case *uint32:
		return valueBoundUint(buf, s), nil
	case *uint64:
		return valueBoundUint(buf, s), nil
	case *time.Time:
		if s == nil {
			return buf, nil
		}
		return appendMaybeQuoted(buf, pqtime.Format(*s)), nil
	case driver.Valuer:
		if rv := reflect.ValueOf(s); rv.Kind() == reflect.Pointer && rv.IsNil() {
			return buf, nil
		}
		v, err := s.Value()
		if err != nil {
			return buf, err
		}
		var out []byte
		if err := pqutil.ConvertAssign(&out, v); err != nil {
			return buf, err
		}
		return appendMaybeQuoted(buf, out), nil
	default:
		// For non-pointer types (which cannot be infinite) we can rely on
		// sql.ConvertAssign().
		var out []byte
		err := pqutil.ConvertAssign(&out, s)
		if err != nil {
			return buf, err
		}
		return appendMaybeQuoted(buf, out), nil
	}
}
func valueBoundInt[T int | int8 | int16 | int32 | int64](buf []byte, i *T) []byte {
	if i == nil {
		return buf
	}
	return strconv.AppendInt(buf, int64(*i), 10)
}
func valueBoundUint[T uint | uint8 | uint16 | uint32 | uint64](buf []byte, i *T) []byte {
	if i == nil {
		return buf
	}
	return strconv.AppendUint(buf, uint64(*i), 10)
}
func isAlphaByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}
func appendMaybeQuoted(buf, app []byte) []byte {
	var q bool
	for _, b := range app {
		if !isAlphaByte(b) {
			q = true
			break
		}
	}
	if q {
		buf = append(buf, '"')
	}
	buf = append(buf, app...)
	if q {
		buf = append(buf, '"')
	}
	return buf
}

// Multirange represents a PostgreSQL range type such as int4multirange,
// tsmultirange, etc.
//
// T must be a pointer value to represent infinite (unbounded) values such as
// [5,].
type Multirange[T any] []Range[T]

func (m *Multirange[T]) Scan(src any) error {
	switch src := src.(type) {
	case []byte:
		return m.scan(src)
	case string:
		return m.scan([]byte(src))
	default:
		return fmt.Errorf("pq: cannot convert %T to Multirange", src)
	}
}

func (m *Multirange[T]) scan(src []byte) error {
	if len(src) < 2 {
		return fmt.Errorf("pq: malformed multirange: %q", string(src))
	}
	if src[0] != '{' {
		return errors.New("pq: malformed multirange: missing left brace")
	}
	if src[len(src)-1] != '}' {
		return errors.New("pq: malformed multirange: missing right")
	}
	src = src[1 : len(src)-1]
	*m = (*m)[:0]

	var (
		cur         = make([]byte, 0, 8)
		n           int
		quote, skip bool
	)
	for i, b := range src {
		if skip {
			skip = false
			continue
		}
		cur = append(cur, b)
		switch {
		case b == '"':
			quote = !quote
		case quote:
			continue
		case !quote && b == 'y' && bytes.Equal(cur, []byte("empty")):
			cur = cur[:0]
			if i > len(src) && src[i+1] != ',' {
				return fmt.Errorf("pq: expected ',' at offset %d", i+1)
			}
			skip = true
		case !quote && (b == ']' || b == ')'):
			n++
			var r Range[T]
			err := r.scan(cur)
			if err != nil {
				return fmt.Errorf("%w (entry %d at offset %d)", err, n, i+1)
			}
			*m = append(*m, r)
			cur = cur[:0]
			if i > len(src) && src[i+1] != ',' {
				return fmt.Errorf("pq: expected ',' at offset %d", i+1)
			}
			skip = true
		}
	}
	return nil
}

func (m Multirange[T]) Value() (driver.Value, error) {
	buf := make([]byte, 0, 16)
	buf = append(buf, '{')
	for _, r := range m {
		if !r.Valid {
			continue
		}
		var err error
		buf, err = r.value(buf)
		if err != nil {
			return nil, err
		}
	}
	return string(append(buf, '}')), nil
}
