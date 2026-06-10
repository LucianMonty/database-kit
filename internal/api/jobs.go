package api

import (
	"context"
	"fmt"
	"sync"
	"time"

	"database-kit/internal/fieldutil"
	"database-kit/internal/monitor"
	"database-kit/internal/monitor/config"
	"database-kit/internal/monitor/report"
	"database-kit/internal/monitor/store"
	"database-kit/internal/querylog"
)

// JobStatus describes the runtime state of a background collection job.
type JobStatus struct {
	Name      string     `json:"name"`
	Enabled   bool       `json:"enabled"`
	Interval  string     `json:"interval"`
	LastRunAt *time.Time `json:"last_run_at,omitempty"`
	NextRunAt *time.Time `json:"next_run_at,omitempty"`
	LastError string     `json:"last_error,omitempty"`
	Running   bool       `json:"running"`
}

type jobEntry struct {
	mu        sync.Mutex
	status    JobStatus
	triggerCh chan struct{}
}

// JobScheduler manages periodic and manually-triggered collection jobs.
type JobScheduler struct {
	cfg     *config.Config
	storage *monitor.Runner
	ql      *querylog.Runner
	fu      *fieldutil.Runner
	entries map[string]*jobEntry
}

func newJobScheduler(cfg *config.Config, st *store.Store) *JobScheduler {
	js := &JobScheduler{
		cfg:     cfg,
		entries: make(map[string]*jobEntry),
	}
	rawDB := st.DB()

	js.storage = monitor.NewRunner(cfg, st, report.DefaultSortOptions())
	js.addEntry("storage", cfg.Jobs.Storage.Enabled && cfg.Jobs.Storage.Interval > 0, cfg.Jobs.Storage.Interval)

	if ql, err := querylog.NewRunner(cfg, rawDB, cfg.Jobs.QueryLog.SlowMS); err == nil {
		js.ql = ql
	} else {
		fmt.Printf("[jobs] query_log init failed: %v\n", err)
	}
	js.addEntry("query_log", cfg.Jobs.QueryLog.Enabled && cfg.Jobs.QueryLog.Interval > 0, cfg.Jobs.QueryLog.Interval)

	if fu, err := fieldutil.NewRunner(cfg, rawDB, cfg.Jobs.FieldUtil.Sample); err == nil {
		js.fu = fu
	} else {
		fmt.Printf("[jobs] field_util init failed: %v\n", err)
	}
	js.addEntry("field_util", cfg.Jobs.FieldUtil.Enabled && cfg.Jobs.FieldUtil.Interval > 0, cfg.Jobs.FieldUtil.Interval)

	return js
}

func (js *JobScheduler) addEntry(name string, enabled bool, interval time.Duration) {
	js.entries[name] = &jobEntry{
		triggerCh: make(chan struct{}, 1),
		status: JobStatus{
			Name:     name,
			Enabled:  enabled,
			Interval: interval.String(),
		},
	}
}

// Start launches all job goroutines. Enabled jobs run on their interval; all jobs respond to triggers.
func (js *JobScheduler) Start(ctx context.Context) {
	js.startEntry(ctx, "storage", js.cfg.Jobs.Storage.Interval, func(ctx context.Context) error {
		return js.storage.Run(ctx)
	})
	if js.ql != nil {
		interval := js.cfg.Jobs.QueryLog.Interval
		js.startEntry(ctx, "query_log", interval, func(ctx context.Context) error {
			return js.ql.Run(ctx, interval)
		})
	}
	if js.fu != nil {
		interval := js.cfg.Jobs.FieldUtil.Interval
		js.startEntry(ctx, "field_util", interval, func(ctx context.Context) error {
			return js.fu.Run(ctx, interval)
		})
	}
}

func (js *JobScheduler) startEntry(ctx context.Context, name string, interval time.Duration, fn func(context.Context) error) {
	e := js.entries[name]
	go func() {
		if e.status.Enabled && interval > 0 {
			js.runLoop(ctx, e, interval, fn)
		} else {
			// Disabled: only respond to manual triggers.
			for {
				select {
				case <-ctx.Done():
					return
				case <-e.triggerCh:
					js.exec(ctx, e, interval, fn)
				}
			}
		}
	}()
}

// Trigger manually fires a job by name (non-blocking).
func (js *JobScheduler) Trigger(name string) error {
	e, ok := js.entries[name]
	if !ok {
		return fmt.Errorf("unknown job %q", name)
	}
	select {
	case e.triggerCh <- struct{}{}:
	default:
	}
	return nil
}

// Statuses returns a snapshot of all jobs' current state.
func (js *JobScheduler) Statuses() []JobStatus {
	names := []string{"storage", "query_log", "field_util"}
	result := make([]JobStatus, 0, len(names))
	for _, name := range names {
		if e, ok := js.entries[name]; ok {
			e.mu.Lock()
			result = append(result, e.status)
			e.mu.Unlock()
		}
	}
	return result
}

func (js *JobScheduler) runLoop(ctx context.Context, e *jobEntry, interval time.Duration, fn func(context.Context) error) {
	js.exec(ctx, e, interval, fn) // run immediately on start

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			js.exec(ctx, e, interval, fn)
		case <-e.triggerCh:
			js.exec(ctx, e, interval, fn)
		}
	}
}

func (js *JobScheduler) exec(ctx context.Context, e *jobEntry, interval time.Duration, fn func(context.Context) error) {
	e.mu.Lock()
	e.status.Running = true
	e.mu.Unlock()

	err := fn(ctx)

	now := time.Now()
	e.mu.Lock()
	e.status.Running = false
	e.status.LastRunAt = &now
	if interval > 0 {
		next := now.Add(interval)
		e.status.NextRunAt = &next
	}
	if err != nil {
		e.status.LastError = err.Error()
	} else {
		e.status.LastError = ""
	}
	e.mu.Unlock()

	if err != nil {
		fmt.Printf("[%s] error: %v\n", e.status.Name, err)
	} else {
		fmt.Printf("[%s] done at %s\n", e.status.Name, now.Format("2006-01-02 15:04:05"))
	}
}
