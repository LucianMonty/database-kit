package fieldutil

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"database-kit/internal/monitor/config"
)

// Runner 编排所有 target 的字段利用率分析、存储和报告流程。
type Runner struct {
	cfg    *config.Config
	store  *fuStore
	sinks  []Sink
	sample int
}

// NewRunner 创建 Runner；db 是与 monitor store 共享的底层 *sql.DB。
func NewRunner(cfg *config.Config, db *sql.DB, sample int, sinks ...Sink) (*Runner, error) {
	st, err := openFUStore(db)
	if err != nil {
		return nil, err
	}
	return &Runner{cfg: cfg, store: st, sinks: sinks, sample: sample}, nil
}

// Run 分析所有 target 在 [now-interval, now] 区间内的字段利用率。
func (r *Runner) Run(ctx context.Context, interval time.Duration) error {
	since := time.Now().UTC().Add(-interval)
	capturedAt := time.Now().UTC()

	var firstErr error
	for i := range r.cfg.Targets {
		t := &r.cfg.Targets[i]
		if err := r.runTarget(ctx, t, since, capturedAt); err != nil {
			fmt.Printf("[field-util][ERROR] target %q: %v\n", t.Name, err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (r *Runner) runTarget(ctx context.Context, t *config.Target, since, capturedAt time.Time) error {
	analyzer, err := newAnalyzer(t)
	if err != nil {
		return err
	}

	tctx, cancel := context.WithTimeout(ctx, t.CollectTimeout)
	defer cancel()

	stats, err := analyzer.Analyze(tctx, since, r.sample)
	if err != nil {
		return fmt.Errorf("analyze: %w", err)
	}

	batchID, err := r.store.nextBatchID(ctx, t.Name)
	if err != nil {
		return fmt.Errorf("next batch id: %w", err)
	}
	if err := r.store.writeBatch(ctx, t.Name, stats, capturedAt, batchID); err != nil {
		return fmt.Errorf("write batch: %w", err)
	}

	rep := buildReport(t.Name, t.Type, capturedAt, since, stats)
	for _, s := range r.sinks {
		if err := s.Emit(ctx, rep); err != nil {
			return fmt.Errorf("sink emit: %w", err)
		}
	}
	return nil
}

func newAnalyzer(t *config.Target) (Analyzer, error) {
	switch t.Type {
	case "clickhouse":
		return NewCHAnalyzer(t), nil
	case "mongodb":
		return NewMongoAnalyzer(t), nil
	case "postgres":
		return NewPGAnalyzer(t), nil
	default:
		return nil, fmt.Errorf("unsupported target type %q for field-util", t.Type)
	}
}
