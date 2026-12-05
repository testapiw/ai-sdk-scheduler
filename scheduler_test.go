package scheduler

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func mustParse(t *testing.T, spec string, loc *time.Location) Schedule {
	t.Helper()
	s, err := Parse(spec, loc)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestCronNext(t *testing.T) {
	utc := time.UTC
	from := time.Date(2026, 12, 5, 10, 17, 30, 0, utc) // Saturday
	for _, c := range []struct{ spec, want string }{
		{"* * * * *", "2026-12-05 10:18"},
		{"*/15 * * * *", "2026-12-05 10:30"},
		{"0 * * * *", "2026-12-05 11:00"},
		{"30 9 * * *", "2026-12-06 09:30"},
		{"0 9 * * mon-fri", "2026-12-07 09:00"},
		{"0 0 1 * *", "2027-01-01 00:00"},
		{"0 0 29 2 *", "2028-02-29 00:00"},
		{"0 12 13 * fri", "2026-12-11 12:00"}, // dom OR dow: Friday 11th comes first
		{"0 0 * * 7", "2026-12-06 00:00"},     // 7 = Sunday
		{"5,10-12 8 * jan *", "2027-01-01 08:05"},
		{"@weekly", "2026-12-06 00:00"},
		{"@hourly", "2026-12-05 11:00"},
	} {
		got := mustParse(t, c.spec, utc).Next(from).Format("2006-01-02 15:04")
		if got != c.want {
			t.Errorf("%q: got %s want %s", c.spec, got, c.want)
		}
	}
	if n := mustParse(t, "@every 90s", utc).Next(from); n.Sub(from) != 90*time.Second {
		t.Fatal("@every")
	}
	for _, bad := range []string{"", "* * * *", "60 * * * *", "* 24 * * *", "* * 0 * *", "5-1 * * * *", "*/0 * * * *", "@every 10ms", "@sometimes"} {
		if _, err := Parse(bad, utc); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestCronDST(t *testing.T) {
	ber, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Skip("no tzdata")
	}
	// 2027-03-28 02:00 → 03:00 in Berlin: a 02:30 job does not run that day.
	s := mustParse(t, "30 2 * * *", ber)
	got := s.Next(time.Date(2027, 3, 27, 12, 0, 0, 0, ber))
	if got.Format("01-02 15:04") != "03-29 02:30" {
		t.Fatalf("got %s", got)
	}
	got = mustParse(t, "0 9 * * *", ber).Next(time.Date(2027, 3, 28, 1, 0, 0, 0, ber))
	if got.Format("01-02 15:04 MST") != "03-28 09:00 CEST" {
		t.Fatalf("got %s", got)
	}
}

func BenchmarkCronNext(b *testing.B) {
	s, _ := Parse("0 9 * * mon-fri", time.UTC)
	t := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	b.ReportAllocs()
	for b.Loop() {
		s.Next(t)
	}
}

type rec struct {
	mu  sync.Mutex
	out []string
}

func (r *rec) JobRun(name, outcome string, _ time.Duration) {
	r.mu.Lock()
	r.out = append(r.out, name+":"+outcome)
	r.mu.Unlock()
}

func (r *rec) count(s string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, o := range r.out {
		if o == s {
			n++
		}
	}
	return n
}

func quiet() *slog.Logger { return slog.New(slog.NewJSONHandler(io.Discard, nil)) }

func waitFor(t *testing.T, f func() bool) {
	t.Helper()
	for d := time.Now().Add(5 * time.Second); time.Now().Before(d); time.Sleep(5 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatal("timeout")
}

func TestRunOverlapPanicAndShutdown(t *testing.T) {
	r := &rec{}
	s := New(Config{Observer: r, Logger: quiet()})
	var ticks atomic.Int32
	release := make(chan struct{})
	must(t, s.Add("tick", "@every 1s", func(context.Context) error { ticks.Add(1); return nil }, Options{RunOnStart: true}))
	must(t, s.Add("slow", "@every 1s", func(ctx context.Context) error {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return ctx.Err()
	}, Options{RunOnStart: true}))
	must(t, s.Add("boom", "@every 1h", func(context.Context) error { panic("x") }, Options{RunOnStart: true}))
	if err := s.Add("tick", "@every 1s", func(context.Context) error { return nil }, Options{}); err == nil {
		t.Fatal("duplicate accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() { done <- s.Run(ctx) }()
	waitFor(t, func() bool {
		return ticks.Load() >= 2 && r.count("slow:skipped_overlap") >= 1 && r.count("boom:panic") == 1
	})
	cancel() // running "slow" gets ctx cancelled and Run waits for it
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	close(release)
	if r.count("slow:error") != 1 {
		t.Fatalf("slow must finish with ctx error on shutdown: %v", r.out)
	}
	var boom *Info
	for _, j := range s.Jobs() {
		if j.Name == "boom" {
			boom = &j
		}
	}
	if boom == nil || boom.Last == nil || boom.Last.Outcome != "panic" || boom.Next.IsZero() {
		t.Fatalf("%+v", boom)
	}
}

type fakeLock struct {
	mu   sync.Mutex
	held map[string]bool
}

func (l *fakeLock) TryLock(_ context.Context, key string, _ time.Duration) (func(), bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.held[key] {
		return nil, false, nil
	}
	l.held[key] = true
	return func() { l.mu.Lock(); delete(l.held, key); l.mu.Unlock() }, true, nil
}

func TestLockAndRunNow(t *testing.T) {
	lock := &fakeLock{held: map[string]bool{"scheduler:report": true}} // another instance holds it
	r := &rec{}
	s := New(Config{Observer: r, Logger: quiet()})
	var n atomic.Int32
	must(t, s.Add("report", "0 3 * * *", func(context.Context) error { n.Add(1); return errors.New("smtp down") }, Options{Lock: lock}))
	res, err := s.RunNow(context.Background(), "report")
	if err != nil || res.Outcome != "skipped_lock" || n.Load() != 0 {
		t.Fatalf("%+v %v", res, err)
	}
	delete(lock.held, "scheduler:report")
	res, err = s.RunNow(context.Background(), "report")
	if err == nil || res.Outcome != "error" || n.Load() != 1 || lock.held["scheduler:report"] {
		t.Fatalf("%+v %v held=%v", res, err, lock.held)
	}
	if _, err := s.RunNow(context.Background(), "nope"); err == nil {
		t.Fatal("unknown job")
	}
}

func TestMissedActivationsRunOnce(t *testing.T) {
	s := New(Config{Logger: quiet()})
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return now }
	var n atomic.Int32
	must(t, s.Add("m", "* * * * *", func(context.Context) error { n.Add(1); return nil }, Options{}))
	now = now.Add(time.Hour) // laptop slept for an hour
	next := s.dispatch(context.Background(), now)
	s.wg.Wait()
	if n.Load() != 1 || !next.Equal(now.Add(time.Minute)) {
		t.Fatalf("runs %d next %s", n.Load(), next)
	}
}

func TestJitter(t *testing.T) {
	s := New(Config{Logger: quiet()})
	s.rnd = func(n int64) int64 { return n - 1 }
	must(t, s.Add("j", "@hourly", func(context.Context) error { return nil }, Options{Jitter: time.Minute}))
	if j := s.Jobs()[0]; j.Next.Minute() != 0 || j.Next.Second() != 59 {
		t.Fatalf("next %s", j.Next)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
