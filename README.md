# ai-sdk-scheduler

Job scheduler for Go services: cron expressions and intervals, time zones and DST,
jitter, no overlapping runs, cluster-wide single execution through a `Locker`,
panic recovery, metrics hook, graceful shutdown. Standard library only.

```
go get github.com/testapiw/ai-sdk-scheduler@latest
```

## Purpose

Periodic work every project has: cleanup of expired sessions and holds, nightly reports,
sitemap/feed rebuilds, statistics roll-ups, exchange-rate refresh, reminder emails,
retrying stuck outbox rows. One small, tested component instead of `time.Ticker` loops
scattered across the code.

## How it works

```mermaid
flowchart LR
    A["Add(name, spec, job, Options)"] --> T["job table<br/>next activation per job"]
    T --> L["Run loop: one timer<br/>for the nearest activation"]
    L -->|due| O{"already running?"}
    O -- yes --> SK["skipped_overlap"]
    O -- no --> K{"Locker.TryLock<br/>(if set)"}
    K -- "held elsewhere" --> SL["skipped_lock"]
    K -- ok --> J["job(ctx) in a goroutine<br/>timeout, panic → error"]
    J --> R["Result → Observer, log, Jobs()"]
    L -->|"ctx done"| S["cancel running jobs, wait"]
```

Missed activations (process paused, clock jump) run once, not once per missed slot.

## Specs

| Spec | Meaning |
|---|---|
| `*/5 * * * *` | every 5 minutes |
| `30 2 * * *` | 02:30 daily (skipped on the day DST jumps over 02:30) |
| `0 9 * * mon-fri` | 09:00 on weekdays |
| `0 0 1 * *` | midnight on the 1st |
| `0 12 13 * fri` | noon on the 13th **or** on Fridays (Vixie cron) |
| `@hourly` `@daily` `@weekly` `@monthly` `@yearly` | macros |
| `@every 90s` | fixed interval from the previous activation (≥ 1 s) |

Fields: minute hour day-of-month month day-of-week; `*`, `n`, `a-b`, `a-b/s`, `*/s`,
lists; names `jan`–`dec`, `sun`–`sat`; Sunday is 0 or 7.

## Use

```go
s := scheduler.New(scheduler.Config{Location: berlin, Logger: log, Observer: obs})
s.Add("sessions-cleanup", "*/10 * * * *", store.DeleteExpiredSessions, scheduler.Options{Timeout: time.Minute})
s.Add("daily-report", "0 6 * * *", func(ctx context.Context) error {
    return q.Publish(ctx, queue.Message{ID: "report:" + time.Now().Format("2006-01-02"), Subject: "cmd.reports.daily"})
}, scheduler.Options{Lock: pgLocker, Jitter: 30 * time.Second})
go s.Run(ctx)

s.Jobs()                         // name, spec, next, running, last result — for an admin page
s.RunNow(ctx, "daily-report")    // "run now" button
```

With several instances, set `Options.Lock` (PostgreSQL advisory lock, NATS KV, Redis)
so that one instance runs each activation; or publish a deduplicated queue message
(`ID` = job + slot) and let the queue's dedup guarantee one execution.

## Performance

`Next` for a cron spec: ~1.2 µs, 0 allocations (bit sets, no minute-by-minute search).
The scheduler goroutine sleeps until the nearest activation.

## For AI agents

Skill: [`skills/scheduler/SKILL.md`](skills/scheduler/SKILL.md).

License: MIT.
