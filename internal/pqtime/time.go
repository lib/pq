package pqtime

import (
	"errors"
	"strings"
	"time"
)

// ParseTime parses a time like "15:04:05".
func ParseTime(s []byte, withTimezone bool) (time.Time, error) {
	str := string(s)

	f := "15:04:05"
	if withTimezone {
		f = "15:04:05-07"
		// PostgreSQL just sends the hour if the minute and second is 0:
		//   22:04:59+00
		//   22:04:59+08
		//   22:04:59+08:30
		//   22:04:59+08:30:40
		//   23:00:00.112321+02:12:13
		// So add those to the format string.
		c := strings.Count(str, ":")
		if c > 3 {
			f = "15:04:05-07:00:00"
		} else if c > 2 {
			f = "15:04:05-07:00"
		}
	}

	// Go doesn't parse 24:00, so manually set that to midnight on Jan 2. 24:00
	// is never with subseconds but may have a timezone:
	//   24:00:00
	//   24:00:00+08
	//   24:00:00-08:01:01
	var is2400Time bool
	if strings.HasPrefix(str, "24:00:00") {
		is2400Time = true
		if len(str) > 8 {
			str = "00:00:00" + str[8:]
		} else {
			str = "00:00:00"
		}
	}

	t, err := time.Parse(f, str)
	if err != nil {
		return time.Time{}, errors.New("pq: " + err.Error())
	}
	if is2400Time {
		t = t.Add(24 * time.Hour)
	}
	// TODO(v2): it uses UTC, which it shouldn't. But I'm afraid changing it now
	// will break people's code.
	//if typ == oid.T_time {
	//	// Don't use UTC but time.FixedZone("", 0)
	//	t = t.In(globalLocationCache.getLocation(0))
	//}
	return t, nil
}
