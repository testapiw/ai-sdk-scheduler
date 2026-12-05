package scheduler

import (
	"fmt"
	"math/bits"
	"strconv"
	"strings"
	"time"
)

// Schedule returns the next activation strictly after t.
type Schedule interface {
	Next(t time.Time) time.Time
}

// Parse accepts:
//
//	"m h dom mon dow"  5-field cron: *, n, a-b, a-b/s, */s, lists a,b; names jan-dec, sun-sat; dow 0 or 7 = Sunday
//	"@yearly" "@monthly" "@weekly" "@daily" "@hourly"
//	"@every 90s"       fixed interval (time.ParseDuration, >= 1s), from the previous activation
//
// Times are evaluated in loc (nil → time.Local). When both dom and dow are
// restricted a day matches either (Vixie cron). Times skipped by a DST jump do not run.
func Parse(spec string, loc *time.Location) (Schedule, error) {
	if loc == nil {
		loc = time.Local
	}
	s := strings.TrimSpace(spec)
	if rest, ok := strings.CutPrefix(s, "@every "); ok {
		d, err := time.ParseDuration(strings.TrimSpace(rest))
		if err != nil || d < time.Second {
			return nil, fmt.Errorf("scheduler: %q: expected @every <duration >= 1s>", spec)
		}
		return every(d), nil
	}
	switch s {
	case "@yearly", "@annually":
		s = "0 0 1 1 *"
	case "@monthly":
		s = "0 0 1 * *"
	case "@weekly":
		s = "0 0 * * 0"
	case "@daily", "@midnight":
		s = "0 0 * * *"
	case "@hourly":
		s = "0 * * * *"
	}
	f := strings.Fields(s)
	if len(f) != 5 {
		return nil, fmt.Errorf("scheduler: %q: expected 5 fields (minute hour day-of-month month day-of-week) or @macro", spec)
	}
	c := &cron{loc: loc}
	var err error
	if c.min, _, err = field(f[0], 0, 59, nil); err != nil {
		return nil, fmt.Errorf("scheduler: %q minute: %w", spec, err)
	}
	if c.hour, _, err = field(f[1], 0, 23, nil); err != nil {
		return nil, fmt.Errorf("scheduler: %q hour: %w", spec, err)
	}
	var domStar, dowStar bool
	if c.dom, domStar, err = field(f[2], 1, 31, nil); err != nil {
		return nil, fmt.Errorf("scheduler: %q day-of-month: %w", spec, err)
	}
	if c.month, _, err = field(f[3], 1, 12, months); err != nil {
		return nil, fmt.Errorf("scheduler: %q month: %w", spec, err)
	}
	if c.dow, dowStar, err = field(f[4], 0, 7, days); err != nil {
		return nil, fmt.Errorf("scheduler: %q day-of-week: %w", spec, err)
	}
	if c.dow&(1<<7) != 0 {
		c.dow |= 1
	}
	c.dayOr = !domStar && !dowStar
	return c, nil
}

var (
	months = []string{"jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"}
	days   = []string{"sun", "mon", "tue", "wed", "thu", "fri", "sat"}
)

// field parses one cron field into a bit set; star reports an unrestricted "*" or "*/1".
func field(s string, lo, hi int, names []string) (set uint64, star bool, err error) {
	star = s == "*" || s == "*/1"
	for _, part := range strings.Split(s, ",") {
		rng, stepS, hasStep := strings.Cut(part, "/")
		step := 1
		if hasStep {
			if step, err = strconv.Atoi(stepS); err != nil || step <= 0 {
				return 0, false, fmt.Errorf("step %q", stepS)
			}
		}
		a, b := lo, hi
		if rng != "*" {
			as, bs, isRange := strings.Cut(rng, "-")
			if a, err = value(as, lo, hi, names); err != nil {
				return 0, false, err
			}
			b = a
			if isRange {
				if b, err = value(bs, lo, hi, names); err != nil {
					return 0, false, err
				}
			} else if hasStep {
				b = hi
			}
			if a > b {
				return 0, false, fmt.Errorf("range %q", rng)
			}
		}
		for v := a; v <= b; v += step {
			set |= 1 << uint(v)
		}
	}
	return set, star, nil
}

func value(s string, lo, hi int, names []string) (int, error) {
	for i, n := range names {
		if strings.EqualFold(s, n) {
			return i + lo, nil
		}
	}
	v, err := strconv.Atoi(s)
	if err != nil || v < lo || v > hi {
		return 0, fmt.Errorf("value %q: expected %d-%d", s, lo, hi)
	}
	return v, nil
}

type cron struct {
	min, hour, dom, month, dow uint64
	dayOr                      bool
	loc                        *time.Location
}

func (c *cron) dayMatches(t time.Time) bool {
	d := c.dom&(1<<uint(t.Day())) != 0
	w := c.dow&(1<<uint(t.Weekday())) != 0
	if c.dayOr {
		return d || w
	}
	return d && w
}

// nextBit returns the smallest set bit >= from, or -1.
func nextBit(set uint64, from int) int {
	if from > 63 {
		return -1
	}
	m := set >> uint(from)
	if m == 0 {
		return -1
	}
	return from + bits.TrailingZeros64(m)
}

func (c *cron) Next(t time.Time) time.Time {
	t = t.In(c.loc).Truncate(time.Minute).Add(time.Minute)
	limit := t.Year() + 5
	for t.Year() <= limit {
		y, mo, d := t.Date()
		if c.month&(1<<uint(mo)) == 0 {
			nm := nextBit(c.month, int(mo)+1)
			if nm < 0 {
				t = time.Date(y+1, time.Month(nextBit(c.month, 1)), 1, 0, 0, 0, 0, c.loc)
			} else {
				t = time.Date(y, time.Month(nm), 1, 0, 0, 0, 0, c.loc)
			}
			continue
		}
		if !c.dayMatches(t) {
			t = time.Date(y, mo, d+1, 0, 0, 0, 0, c.loc)
			continue
		}
		h := nextBit(c.hour, t.Hour())
		if h < 0 {
			t = time.Date(y, mo, d+1, 0, 0, 0, 0, c.loc)
			continue
		}
		if h != t.Hour() {
			n := time.Date(y, mo, d, h, 0, 0, 0, c.loc)
			if n.Hour() != h || n.Day() != d { // hour skipped by DST
				t = time.Date(y, mo, d, h+1, 0, 0, 0, c.loc)
				continue
			}
			t = n
		}
		m := nextBit(c.min, t.Minute())
		if m < 0 {
			t = time.Date(y, mo, d, t.Hour()+1, 0, 0, 0, c.loc)
			continue
		}
		return time.Date(y, mo, d, t.Hour(), m, 0, 0, c.loc)
	}
	return time.Time{}
}

type every time.Duration

func (e every) Next(t time.Time) time.Time { return t.Add(time.Duration(e)) }
