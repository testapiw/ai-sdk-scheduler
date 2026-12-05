---
name: scheduler
description: Run periodic jobs in Go with github.com/testapiw/ai-sdk-scheduler — cron specs, @every intervals, time zones, no overlap, one instance in a cluster (Locker), run-now, job status. Use when something must happen on a schedule (cleanup, reports, reminders, refreshes).
---

# scheduler — periodic jobs

Module `github.com/testapiw/ai-sdk-scheduler`, package `scheduler`. Standard library only.

## Rules

1. One `*scheduler.Scheduler` per process, built in `main`, `go s.Run(ctx)`; Run returns
   after running jobs finished (their ctx is cancelled on shutdown).
2. Job names are stable, unique, kebab-case (`sessions-cleanup`): they are log fields,
   metric labels and lock keys.
3. Jobs respect `ctx` and are idempotent: a job may be skipped (overlap, lock) or run
   once after a long pause instead of several times.
4. Several instances of the service: every job with side effects gets `Options.Lock`,
   or the job only publishes a queue message with a deterministic `ID`
   (`"report:2026-12-05"`) and a consumer does the work.
5. Long or important work: the job publishes a command to the queue
   (`cmd.<context>.<verb>`); the consumer gets retries and dead letters.
6. Set `Config.Location` explicitly for business times (`Europe/Berlin`); jobs at
   02:00–03:00 local time may be skipped or shifted by DST — prefer other hours.
7. Spread load across instances or providers with `Options.Jitter`.

## Recipes

```go
loc, _ := time.LoadLocation("Europe/Berlin")
s := scheduler.New(scheduler.Config{Location: loc, Logger: log, Observer: jobMetrics})

must(s.Add("holds-expire", "@every 1m", bookings.ExpireHolds, scheduler.Options{Timeout: 30 * time.Second}))
must(s.Add("stats-rollup", "5 * * * *", stats.RollupLastHour, scheduler.Options{Lock: locker}))
must(s.Add("reminders", "0 9 * * *", func(ctx context.Context) error {
    day := time.Now().In(loc).Format("2006-01-02")
    return q.Publish(ctx, queue.Message{ID: "reminders:" + day, Subject: "cmd.reminders.send"})
}, scheduler.Options{}))
go s.Run(ctx)
```

Observer (metrics): `scheduler.Config{Observer: metrics.NewJobs(reg)}` (ai-sdk-metrics) →
`jobs_total{job,outcome}` (`ok|error|panic|skipped_overlap|skipped_lock`), `job_duration_seconds{job}`,
shown by the shared Grafana dashboard.

A Locker over PostgreSQL (lease = session advisory lock on a dedicated connection, or
a row with `locked_until`): `TryLock(ctx, key, ttl) (release func(), ok bool, err error)`.

Validate specs early: `scheduler.Parse(spec, loc)`.

## Testing

Jobs are plain `func(ctx) error` — test them directly. For scheduling, `Parse(spec, loc).Next(t)`
with fixed times; `s.RunNow(ctx, name)` runs a job synchronously with overlap and lock rules.

## Do not

- Do not write `for { time.Sleep(…) }` or bare `time.Ticker` loops for periodic work.
- Do not do heavy work in the job when it can be queued.
- Do not rely on exact-second timing; the resolution is one minute for cron specs.
