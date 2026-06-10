package querylog

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"database-kit/internal/monitor/config"
)

// Runner 编排所有 target 的查询日志采集、存储和报告流程。
type Runner struct {
	cfg    *config.Config
	store  *Store
	sinks  []Sink
	slowMS int64
}

// NewRunner 创建 Runner；db 是与 monitor store 共享的底层 *sql.DB。
func NewRunner(cfg *config.Config, db *sql.DB, slowMS int64, sinks ...Sink) (*Runner, error) {
	st, err := openStore(db)
	if err != nil {
		return nil, err
	}
	return &Runner{cfg: cfg, store: st, sinks: sinks, slowMS: slowMS}, nil
}

// Run 采集所有 target 在 [now-interval, now] 区间内的查询日志。
func (r *Runner) Run(ctx context.Context, interval time.Duration) error {
	since := time.Now().UTC().Add(-interval)
	collectedAt := time.Now().UTC()

	var firstErr error
	for i := range r.cfg.Targets {
		t := &r.cfg.Targets[i]
		if err := r.runTarget(ctx, t, since, collectedAt); err != nil {
			fmt.Printf("[query-log][ERROR] target %q: %v\n", t.Name, err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (r *Runner) runTarget(ctx context.Context, t *config.Target, since, collectedAt time.Time) error {
	col, err := newCollector(t)
	if err != nil {
		return err
	}

	tctx, cancel := context.WithTimeout(ctx, t.CollectTimeout)
	defer cancel()

	entries, err := col.Collect(tctx, since, r.slowMS)
	if err != nil {
		return fmt.Errorf("collect: %w", err)
	}

	// pg_stat_statements 是累计快照，不是事件日志，每次用最新结果替换旧数据。
	if t.Type == "postgres" {
		if err := r.store.truncateTarget(ctx, t.Name); err != nil {
			return fmt.Errorf("truncate pg snapshot: %w", err)
		}
	}

	batchID, err := r.store.nextBatchID(ctx, t.Name)
	if err != nil {
		return fmt.Errorf("next batch id: %w", err)
	}
	if err := r.store.writeBatch(ctx, t.Name, t.Type, entries, collectedAt, batchID); err != nil {
		return fmt.Errorf("write batch: %w", err)
	}

	rep := buildReport(t.Name, t.Type, collectedAt, since, r.slowMS, entries)
	for _, s := range r.sinks {
		if err := s.Emit(ctx, rep); err != nil {
			return fmt.Errorf("sink emit: %w", err)
		}
	}
	return nil
}

func newCollector(t *config.Target) (Collector, error) {
	switch t.Type {
	case "clickhouse":
		return NewCHCollector(t), nil
	case "mongodb":
		return NewMongoCollector(t), nil
	case "postgres":
		return NewPGCollector(t), nil
	default:
		return nil, fmt.Errorf("unsupported target type %q for query-log", t.Type)
	}
}
