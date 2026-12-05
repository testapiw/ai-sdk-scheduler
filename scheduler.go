// Package scheduler runs named jobs on cron or interval schedules in one
// goroutine (a timer for the nearest activation, no polling). Per job: timeout,
// jitter, overlap prevention, optional cluster-wide lock (Locker), panic recovery,
// metrics hook. Run blocks until ctx is done, then waits for running jobs.
// Standard library only. For work that must survive restarts, let the job publish
// a message to a durable queue (ai-sdk-queue) and do the work in the consumer.
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Job is the work; respect ctx (deadline = Options.Timeout, cancelled on shutdown).
type Job func(ctx context.Context) error

// Locker grants a cluster-wide lease so that one instance runs a job activation.
// TryLock returns ok=false when another holder has it; release ends the lease
// early (call it even after errors in the job). Implementations: PostgreSQL
// advisory locks, NATS KV, Redis SET NX PX.
type Locker interface {
	TryLock(ctx context.Context, key string, ttl time.Duration) (release func(), ok bool, err error)
}

// Options per job. Zero values get the defaults noted.
type Options struct {
	Timeout    time.Duration // job ctx deadline; default 10m
	Jitter     time.Duration // random delay [0, Jitter) added to each activation (spread load across instances)
	RunOnStart bool          // also run once when Run starts
	Lock       Locker        // nil → no cluster lock; lease TTL = Timeout
}

// Observer receives every finished run: outcome "ok", "error", "panic", "skipped_overlap", "skipped_lock".
type Observer interface {
	JobRun(name, outcome string, d time.Duration)
}

// Config of a Scheduler.
type Config struct {
	Location *time.Location // cron time zone; nil → time.Local
	Logger   *slog.Logger   // nil → slog.Default()
	Observer Observer
}

// Scheduler holds jobs. Add before or during Run; safe for concurrent use.
type Scheduler struct {
	cfg  Config
	mu   sync.Mutex
	jobs map[string]*entry
	wake chan struct{}
	wg   sync.WaitGroup
	now  func() time.Time
	rnd  func(n int64) int64
}

type entry struct {
	name    string
	spec    string
	sched   Schedule
	job     Job
	o       Options
	next    time.Time
	running atomic.Bool
	last    atomic.Pointer[Result]
}

// Result of the last run of a job.
type Result struct {
	Start    time.Time
	Duration time.Duration
	Outcome  string
	Err      error
}

// Info describes a job for dashboards.
type Info struct {
	Name, Spec string
	Next       time.Time
	Running    bool
	Last       *Result
}

func New(cfg Config) *Scheduler {
	if cfg.Location == nil {
		cfg.Location = time.Local
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Scheduler{cfg: cfg, jobs: map[string]*entry{}, wake: make(chan struct{}, 1),
		now: time.Now, rnd: func(n int64) int64 { return rand.Int64N(n) }}
}

// Add registers a job under a unique name (used for logs, metrics and lock keys).
func (s *Scheduler) Add(name, spec string, job Job, o Options) error {
	if name == "" || job == nil {
		return errors.New("scheduler: name and job are required")
	}
	sc, err := Parse(spec, s.cfg.Location)
	if err != nil {
		return err
	}
	if o.Timeout <= 0 {
		o.Timeout = 10 * time.Minute
	}
	e := &entry{name: name, spec: spec, sched: sc, job: job, o: o}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, dup := s.jobs[name]; dup {
		return fmt.Errorf("scheduler: duplicate job %q", name)
	}
	e.next = s.activation(e, s.now())
	if o.RunOnStart {
		e.next = s.now()
	}
	s.jobs[name] = e
	s.poke()
	return nil
}

// Remove unregisters a job; a running activation finishes.
func (s *Scheduler) Remove(name string) {
	s.mu.Lock()
	delete(s.jobs, name)
	s.mu.Unlock()
	s.poke()
}

func (s *Scheduler) poke() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Scheduler) activation(e *entry, after time.Time) time.Time {
	n := e.sched.Next(after)
	if e.o.Jitter > 0 && !n.IsZero() {
		n = n.Add(time.Duration(s.rnd(int64(e.o.Jitter))))
	}
	return n
}

// Run starts due jobs until ctx is done, then waits for running jobs (their ctx is cancelled).
func (s *Scheduler) Run(ctx context.Context) error {
	jobCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer func() {
		cancel()
		s.wg.Wait()
	}()
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		now := s.now()
		next := s.dispatch(jobCtx, now)
		wait := time.Hour
		if !next.IsZero() {
			wait = max(next.Sub(now), 0)
		}
		timer.Reset(wait)
		select {
		case <-ctx.Done():
			return nil
		case <-s.wake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
		}
	}
}

// dispatch starts every due job and returns the nearest future activation.
func (s *Scheduler) dispatch(ctx context.Context, now time.Time) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	var nearest time.Time
	for _, e := range s.jobs {
		if e.next.IsZero() {
			continue
		}
		if !e.next.After(now) {
			planned := e.next
			e.next = s.activation(e, maxTime(planned, now.Add(-time.Second)))
			if !e.next.After(now) { // missed several activations (sleep, clock jump): run once
				e.next = s.activation(e, now)
			}
			s.start(ctx, e)
		}
		if !e.next.IsZero() && (nearest.IsZero() || e.next.Before(nearest)) {
			nearest = e.next
		}
	}
	return nearest
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func (s *Scheduler) start(ctx context.Context, e *entry) {
	if !e.running.CompareAndSwap(false, true) {
		s.finish(e, Result{Start: s.now(), Outcome: "skipped_overlap"})
		return
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer e.running.Store(false)
		s.finish(e, s.runOnce(ctx, e))
	}()
}

// RunNow runs a job immediately (admin "run now" button), honouring overlap and lock.
func (s *Scheduler) RunNow(ctx context.Context, name string) (Result, error) {
	s.mu.Lock()
	e := s.jobs[name]
	s.mu.Unlock()
	if e == nil {
		return Result{}, fmt.Errorf("scheduler: no job %q", name)
	}
	if !e.running.CompareAndSwap(false, true) {
		r := Result{Start: s.now(), Outcome: "skipped_overlap"}
		s.finish(e, r)
		return r, nil
	}
	defer e.running.Store(false)
	r := s.runOnce(ctx, e)
	s.finish(e, r)
	return r, r.Err
}

func (s *Scheduler) runOnce(ctx context.Context, e *entry) (r Result) {
	r.Start = s.now()
	ctx, cancel := context.WithTimeout(ctx, e.o.Timeout)
	defer cancel()
	if e.o.Lock != nil {
		release, ok, err := e.o.Lock.TryLock(ctx, "scheduler:"+e.name, e.o.Timeout)
		if err != nil {
			r.Outcome, r.Err = "error", fmt.Errorf("lock: %w", err)
			return r
		}
		if !ok {
			r.Outcome = "skipped_lock"
			return r
		}
		defer release()
	}
	defer func() {
		if p := recover(); p != nil {
			r.Outcome, r.Err = "panic", fmt.Errorf("panic: %v", p)
		}
		r.Duration = s.now().Sub(r.Start)
	}()
	if err := e.job(ctx); err != nil {
		r.Outcome, r.Err = "error", err
		return r
	}
	r.Outcome = "ok"
	return r
}

func (s *Scheduler) finish(e *entry, r Result) {
	e.last.Store(&r)
	if s.cfg.Observer != nil {
		s.cfg.Observer.JobRun(e.name, r.Outcome, r.Duration)
	}
	log := s.cfg.Logger
	switch r.Outcome {
	case "ok":
		log.Debug("job done", "job", e.name, "duration_ms", r.Duration.Milliseconds())
	case "skipped_overlap", "skipped_lock":
		log.Debug("job skipped", "job", e.name, "reason", r.Outcome)
	default:
		log.Error("job failed", "job", e.name, "outcome", r.Outcome, "err", r.Err.Error(),
			"duration_ms", r.Duration.Milliseconds())
	}
}

// Jobs lists jobs sorted by name.
func (s *Scheduler) Jobs() []Info {
	s.mu.Lock()
	out := make([]Info, 0, len(s.jobs))
	for _, e := range s.jobs {
		out = append(out, Info{Name: e.name, Spec: e.spec, Next: e.next, Running: e.running.Load(), Last: e.last.Load()})
	}
	s.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
