package pq

import (
	"database/sql"
	"database/sql/driver"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq/internal/pqtest"
)

func (r Range[T]) string() string {
	var zero T
	s := fmt.Sprintf("Range[%T]{Valid:%v, ", zero, r.Valid)

	lv := reflect.ValueOf(r.Lower)
	if lv.Kind() == reflect.Pointer {
		if lv.IsNil() {
			s += "Lower:<nil>"
		} else {
			s += fmt.Sprintf("Lower:%v", lv.Elem().Interface())
		}

		uv := reflect.ValueOf(r.Upper)
		if uv.IsNil() {
			s += ", Upper:<nil>"
		} else {
			s += fmt.Sprintf(", Upper:%v", uv.Elem().Interface())
		}
	} else {
		s += fmt.Sprintf("Lower:%v, Upper:%v", r.Lower, r.Upper)
	}
	return fmt.Sprintf("%s, LowerInclusive:%v, UpperInclusive:%v}", s, r.LowerInclusive, r.UpperInclusive)
}

func (m Multirange[T]) string() string {
	var out string
	for i, r := range m {
		if i > 0 {
			out += ", "
		}
		out += r.string()
	}
	return "{ " + out + " }"
}

type rangeType struct{ t string }

func (v *rangeType) Scan(s any) error            { v.t = string(s.(string)); return nil }
func (v rangeType) Value() (driver.Value, error) { return v.t, nil }

func TestRangeScan(t *testing.T) {
	z := time.FixedZone("", 0)
	tests := []struct {
		rng interface {
			sql.Scanner
			string() string
		}
		in   any
		want interface {
			driver.Valuer
			string() string
		}
		wantErr string
	}{
		{&Range[int]{}, `[0,10)`, &Range[int]{Valid: true, Lower: 0, Upper: 10, LowerInclusive: true}, ``},
		{&Range[int8]{}, `(0,10]`, &Range[int8]{Valid: true, Lower: 0, Upper: 10, UpperInclusive: true}, ``},
		{&Range[int64]{}, `("0","10"]`, &Range[int64]{Valid: true, Lower: 0, Upper: 10, UpperInclusive: true}, ``},
		{&Range[*int]{}, `[5,]`, &Range[*int]{Valid: true, Lower: pqtest.Ptr(5), LowerInclusive: true, UpperInclusive: true}, ``},
		{&Range[*int8]{}, `[,]`, &Range[*int8]{Valid: true, LowerInclusive: true, UpperInclusive: true}, ``},
		{&Range[*int16]{}, `(,)`, &Range[*int16]{Valid: true}, ``},
		{&Range[*int32]{}, `("","")`, &Range[*int32]{Valid: true}, ``},
		{&Range[*int64]{Valid: true, Lower: pqtest.Ptr(int64(1)), Upper: pqtest.Ptr(int64(2)), LowerInclusive: true, UpperInclusive: true}, `(,)`, &Range[*int64]{Valid: true}, ``},

		{&Range[int32]{}, `empty`, &Range[int32]{}, ``},
		{&Range[int]{Valid: false}, `[0,10)`, &Range[int]{Valid: true, Lower: 0, Upper: 10, LowerInclusive: true}, ``},

		{&Range[int]{Lower: 1, Upper: 2}, `(0,)`, &Range[int]{Valid: true, Lower: 1, Upper: 2}, `pq: type must be pointer to scan infinite (unbounded) values`},
		{&Range[int]{}, `(empty)`, &Range[int]{Valid: true}, `pq: malformed range: missing comma in "(empty)"`},
		{&Range[int]{}, `]0,10)`, &Range[int]{Valid: true}, `pq: malformed range: missing left parenthesis or bracket in "]0,10)"`},
		{&Range[int]{}, `[0,10[`, &Range[int]{Valid: true}, `pq: malformed range: missing right parenthesis or bracket in "[0,10["`},
		{&Range[int]{}, `,]`, &Range[int]{Valid: true}, `pq: malformed range: ",]"`},
		{&Range[int]{}, `(1,str)`, &Range[int]{Valid: true, Lower: 1}, `pq: malformed range upper value: converting driver.Value type string ("str") to a int: invalid syntax`},
		{&Range[int]{}, `(str,1)`, &Range[int]{Valid: true}, `pq: malformed range lower value: converting driver.Value type string ("str") to a int: invalid syntax`},
		{&Range[int]{}, `("1,1")`, &Range[int]{Valid: true}, `pq: malformed range lower value: converting driver.Value type string ("\"1") to a int: invalid syntax`},
		{&Range[int]{}, `("0",1")`, &Range[int]{Valid: true}, `pq: malformed range upper value: converting driver.Value type string ("1\"") to a int: invalid syntax`},

		{&Range[time.Time]{}, `(2021-02-03,2025-06-09)`, &Range[time.Time]{Valid: true, Lower: time.Date(2021, 2, 3, 0, 0, 0, 0, z), Upper: time.Date(2025, 6, 9, 0, 0, 0, 0, z)}, ``},
		{&Range[time.Time]{}, `(2021-02-03 14:15:16,2025-06-09 19:23:29)`, &Range[time.Time]{
			Valid: true, Lower: time.Date(2021, 2, 3, 14, 15, 16, 0, z), Upper: time.Date(2025, 6, 9, 19, 23, 29, 0, z)}, ``},

		{&Range[time.Time]{}, `(,2020-01-01)`, &Range[time.Time]{Valid: true}, `pq: type must be pointer to scan infinite (unbounded) values`},
		{&Range[*time.Time]{}, `(,2020-01-01)`, &Range[*time.Time]{Valid: true,
			Upper: pqtest.Ptr(time.Date(2020, 1, 1, 0, 0, 0, 0, z))}, ``},

		{&Range[rangeType]{}, `(a,z)`, &Range[rangeType]{Valid: true, Lower: rangeType{"a"}, Upper: rangeType{"z"}}, ``},
		{&Range[*rangeType]{}, `(a,z)`, &Range[*rangeType]{Valid: true, Lower: &rangeType{"a"}, Upper: &rangeType{"z"}}, ``},
		{&Range[*rangeType]{}, `(,)`, &Range[*rangeType]{Valid: true}, ``},

		{&Multirange[int]{}, `{}`, &Multirange[int]{}, ``},
		{&Multirange[int]{}, `{(123,456),[78,9]}`, &Multirange[int]{
			{Valid: true, Lower: 123, Upper: 456}, {Valid: true, Lower: 78, Upper: 9, LowerInclusive: true, UpperInclusive: true},
		}, ``},
		{&Multirange[string]{}, `{("a []()","b []()"),["c []()","d []()"]}`, &Multirange[string]{
			{Valid: true, Lower: `a []()`, Upper: `b []()`}, {Valid: true, Lower: `c []()`, Upper: `d []()`, LowerInclusive: true, UpperInclusive: true},
		}, ``},
		{&Multirange[int]{}, `{empty}`, &Multirange[int]{}, ``},
		{&Multirange[int]{}, `{empty,empty,(1,2)}`, &Multirange[int]{{Valid: true, Lower: 1, Upper: 2}}, ``},
		{&Multirange[string]{}, `{("EMPTY","empty")}`, &Multirange[string]{{Valid: true, Lower: "EMPTY", Upper: "empty"}}, ``},

		{&Multirange[int]{}, ``, &Multirange[int]{}, `pq: malformed multirange: ""`},
		{&Multirange[int]{}, `empty`, &Multirange[int]{}, `pq: malformed multirange: missing left brace`},

		{&Multirange[int]{}, `{(,)}`, &Multirange[int]{}, `pq: type must be pointer to scan infinite (unbounded) values (entry 1 at offset 3)`},
		{&Multirange[*int]{}, `{(,)}`, &Multirange[*int]{{Valid: true}}, ``},
	}

	t.Parallel()
	for _, tt := range tests {
		t.Run(strings.TrimPrefix(fmt.Sprintf("%T", tt.rng), "*pq."), func(t *testing.T) {
			err := tt.rng.Scan(tt.in)
			if !pqtest.ErrorContains(err, tt.wantErr) {
				t.Fatalf("wrong error:\nhave: %s\nwant: %s", err, tt.wantErr)
			}
			if have, want := tt.rng.string(), tt.want.string(); have != want {
				t.Fatalf("\nhave: %v\nwant: %v", have, want)
			}

			if str, ok := tt.in.(string); err == nil && ok {
				// Run again but with []byte input instead of string.
				err := tt.rng.Scan([]byte(str))
				if !pqtest.ErrorContains(err, tt.wantErr) {
					t.Fatalf("wrong error:\nhave: %s\nwant: %s", err, tt.wantErr)
				}
				if have, want := tt.rng.string(), tt.want.string(); have != want {
					t.Fatalf("\nhave: %v\nwant: %v", have, want)
				}
			}
		})
	}
}

func TestRangeScanBackend(t *testing.T) {
	pqtest.SkipCockroach(t) // Doesn't implement ranges.
	z := time.FixedZone("", 0)
	tests := []struct {
		s    string
		scan interface {
			sql.Scanner
			string() string
		}
		want interface {
			string() string
		}
	}{
		{`'(1,2)'::numrange`, new(Range[int16]), &Range[int16]{Valid: true, Lower: 1, Upper: 2}},
		{`'empty'::numrange`, new(Range[int]), &Range[int]{}},
		{`'empty'::tstzrange`, new(Range[int]), &Range[int]{}},

		{`'("2020-02-03 00:00:00+08:00",2025-04-05)'::tstzrange`, new(Range[time.Time]), &Range[time.Time]{
			Valid: true, Lower: time.Date(2020, 2, 2, 16, 0, 0, 0, z), Upper: time.Date(2025, 4, 5, 0, 0, 0, 0, z)}},
		{`'("2020-02-03 00:00:00+08:00",2025-04-05)'::tsrange`, new(Range[time.Time]), &Range[time.Time]{
			Valid: true, Lower: time.Date(2020, 2, 3, 00, 0, 0, 0, z), Upper: time.Date(2025, 4, 5, 0, 0, 0, 0, z)}},
		{`'["2020-02-03",2025-04-05)'::daterange`, new(Range[time.Time]), &Range[time.Time]{
			Valid: true, LowerInclusive: true, Lower: time.Date(2020, 2, 3, 00, 0, 0, 0, z), Upper: time.Date(2025, 4, 5, 0, 0, 0, 0, z)}},

		{`'("2020-02-03 00:00:00+08:00",2025-04-05)'::tstzrange`, new(Range[*time.Time]), &Range[*time.Time]{
			Valid: true, Lower: pqtest.Ptr(time.Date(2020, 2, 2, 16, 0, 0, 0, z)), Upper: pqtest.Ptr(time.Date(2025, 4, 5, 0, 0, 0, 0, z))}},
		{`'("2020-02-03 00:00:00+08:00",2025-04-05)'::tsrange`, new(Range[*time.Time]), &Range[*time.Time]{
			Valid: true, Lower: pqtest.Ptr(time.Date(2020, 2, 3, 00, 0, 0, 0, z)), Upper: pqtest.Ptr(time.Date(2025, 4, 5, 0, 0, 0, 0, z))}},
		{`'["2020-02-03",2025-04-05)'::daterange`, new(Range[*time.Time]), &Range[*time.Time]{
			Valid: true, LowerInclusive: true, Lower: pqtest.Ptr(time.Date(2020, 2, 3, 00, 0, 0, 0, z)), Upper: pqtest.Ptr(time.Date(2025, 4, 5, 0, 0, 0, 0, z))}},

		{`'(1,2)'::pqgotestrange`, new(Range[string]), &Range[string]{Valid: true, Lower: "1", Upper: "2"}},
		{`'("hello [world]","z$""''")'::pqgotestrange`, new(Range[string]), &Range[string]{Valid: true, Lower: "hello [world]", Upper: `z$""'`}},
		{`'("hello [world]","z$""''")'::pqgotestrange`, new(Range[rangeType]), &Range[rangeType]{Valid: true, Lower: rangeType{"hello [world]"}, Upper: rangeType{`z$""'`}}},

		{`'{("hello [world]","z$""''")}'::pqgotestmultirange`, new(Multirange[rangeType]), &Multirange[rangeType]{{Valid: true, Lower: rangeType{"hello [world]"}, Upper: rangeType{`z$""'`}}}},
	}

	db := pqtest.MustDB(t)
	pqtest.Exec(t, db, `drop type if exists pqgotestrange`) // Just in case a previous Cleanup failed
	pqtest.Exec(t, db, `create type pqgotestrange as range (subtype=text);`)
	t.Cleanup(func() { pqtest.Exec(t, db, `drop type if exists pqgotestrange`) })
	for _, tt := range tests {
		t.Run("", func(t *testing.T) {
			err := db.QueryRow(`select ` + tt.s).Scan(tt.scan)
			if err != nil {
				t.Error(err)
			}
			if have, want := tt.scan.string(), tt.want.string(); have != want {
				t.Errorf("\nhave: %v\nwant: %v", have, want)
			}
		})
	}
}

func TestRangeValue(t *testing.T) {
	z := time.FixedZone("", 0)
	tests := []struct {
		rng     driver.Valuer
		want    any
		wantErr string
	}{
		{Range[int]{}, `empty`, ``},
		{Range[*int]{}, `empty`, ``},

		{Range[int]{Valid: true}, `(0,0)`, ``},
		{Range[int]{Valid: true, LowerInclusive: true, UpperInclusive: true}, `[0,0]`, ``},
		{Range[int]{Valid: true, LowerInclusive: true, UpperInclusive: true, Lower: 1, Upper: 2}, `[1,2]`, ``},

		{Range[*int]{Valid: true}, `(,)`, ``},
		{Range[*uint8]{Valid: true, LowerInclusive: true, UpperInclusive: true}, `[,]`, ``},
		{Range[*int16]{Valid: true, LowerInclusive: true, UpperInclusive: true, Lower: pqtest.Ptr(int16(2))}, `[2,]`, ``},
		{Range[*uint32]{Valid: true, LowerInclusive: true, UpperInclusive: true, Upper: pqtest.Ptr(uint32(2))}, `[,2]`, ``},
		{Range[*uint64]{Valid: true, Lower: pqtest.Ptr(uint64(2)), Upper: pqtest.Ptr(uint64(3))}, `(2,3)`, ``},

		{Range[time.Time]{Valid: true}, `("0001-01-01T00:00:00Z","0001-01-01T00:00:00Z")`, ``},
		{Range[*time.Time]{Valid: true}, `(,)`, ``},
		{Range[*time.Time]{Valid: true, Lower: pqtest.Ptr(time.Date(2020, 2, 2, 16, 0, 0, 0, z)), Upper: pqtest.Ptr(time.Date(2025, 4, 5, 0, 0, 0, 0, z))},
			`("2020-02-02 16:00:00Z","2025-04-05 00:00:00Z")`, ``},

		{Range[rangeType]{Valid: true, Lower: rangeType{"a b"}, Upper: rangeType{"c d"}}, `("a b","c d")`, ``},
		{Range[*rangeType]{Valid: true, Lower: &rangeType{"a b"}, Upper: &rangeType{"c d"}}, `("a b","c d")`, ``},
		{Range[*rangeType]{Valid: true, Lower: &rangeType{"a b"}}, `("a b",)`, ``},

		{Multirange[*rangeType]{{}, {Valid: true, Lower: &rangeType{"a b"}}}, `{("a b",)}`, ``},
	}

	t.Parallel()
	for _, tt := range tests {
		n := strings.TrimPrefix(strings.TrimPrefix(fmt.Sprintf("%T", tt.rng), "*pq."), "pq.")
		t.Run(n, func(t *testing.T) {
			have, err := tt.rng.Value()
			if !pqtest.ErrorContains(err, tt.wantErr) {
				t.Errorf("wrong error:\nhave: %s\nwant: %s", err, tt.wantErr)
			}
			if !reflect.DeepEqual(have, tt.want) {
				t.Errorf("\nhave: %#v\nwant: %#v", have, tt.want)
			}
		})
	}
}

func TestRangeValueBackend(t *testing.T) {
	pqtest.SkipCockroach(t) // Doesn't implement ranges.
	tests := []struct {
		v       driver.Valuer
		want    string
		wantErr string
	}{
		{Range[int]{}, `empty`, ``},
		{Range[*int8]{}, `empty`, ``},
		{Range[int]{Valid: true, Lower: 2, Upper: 3}, `(2,3)`, ``},
		{Range[int]{Valid: true, Lower: 2, Upper: 3, LowerInclusive: true, UpperInclusive: true}, `[2,3]`, ``},

		{Range[int]{Valid: true, Lower: 3, Upper: 2}, ``, `pq: range lower bound must be less than or equal to range upper bound`},
	}

	db := pqtest.MustDB(t)
	t.Parallel()
	for _, tt := range tests {
		rows, err := db.Query(`select $1::numrange as rng`, tt.v)
		if !pqtest.ErrorContains(err, tt.wantErr) {
			t.Errorf("wrong error:\nhave: %s\nwant: %s", err, tt.wantErr)
		}
		if err == nil {
			have := pqtest.ReadRows[string](t, rows)[0]["rng"]
			if !reflect.DeepEqual(have, tt.want) {
				t.Errorf("\nhave: %v\nwant: %v", have, tt.want)
			}
		}
	}
}
