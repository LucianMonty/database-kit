package monitor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"database-kit/internal/monitor/collector"
	"database-kit/internal/monitor/config"
	"database-kit/internal/monitor/report"
	"database-kit/internal/monitor/store"
)

// Runner 编排所有 target 的采集、存储和报告流程。
type Runner struct {
	cfg      *config.Config
	store    *store.Store
	sinks    []report.Sink
	sortOpts report.SortOptions
}

// TimeRange 可选地以批次号约束趋势对比窗口。
// FromBatch 和 ToBatch 均为 nil 时，行为与原有逻辑完全一致。
type TimeRange struct {
	FromBatch *int // 基线批次号；nil = 使用 QueryPrev（原逻辑）
	ToBatch   *int // 目标批次号；nil = 实时采集
}

// NewRunner 创建 Runner。store 和 sinks 由调用方注入。
func NewRunner(cfg *config.Config, st *store.Store, sortOpts report.SortOptions, sinks ...report.Sink) *Runner {
	return &Runner{cfg: cfg, store: st, sinks: sinks, sortOpts: sortOpts}
}

// Run 依次处理每个 target，单个失败不影响其他 target。
// 行为与引入批次功能前完全一致。
func (r *Runner) Run(ctx context.Context) error {
	var errs []error
	for i := range r.cfg.Targets {
		t := &r.cfg.Targets[i]
		if err := r.runTarget(ctx, t); err != nil {
			errs = append(errs, fmt.Errorf("target %q: %w", t.Name, err))
			fmt.Printf("[ERROR] target %q failed: %v\n", t.Name, err)
		}
	}
	return errors.Join(errs...)
}

// RunWithRange 以可选批次范围运行。
// FromBatch=nil, ToBatch=nil 时委托给 Run（原有逻辑不变）。
func (r *Runner) RunWithRange(ctx context.Context, tr TimeRange) error {
	if tr.FromBatch == nil && tr.ToBatch == nil {
		return r.Run(ctx)
	}
	var errs []error
	for i := range r.cfg.Targets {
		t := &r.cfg.Targets[i]
		if err := r.runTargetWithRange(ctx, t, tr); err != nil {
			errs = append(errs, fmt.Errorf("target %q: %w", t.Name, err))
			fmt.Printf("[ERROR] target %q failed: %v\n", t.Name, err)
		}
	}
	return errors.Join(errs...)
}

// runTarget 是原有的实时采集路径，行为不变。
func (r *Runner) runTarget(ctx context.Context, t *config.Target) error {
	tctx, cancel := context.WithTimeout(ctx, t.CollectTimeout)
	defer cancel()

	col, err := newCollector(t)
	if err != nil {
		return fmt.Errorf("create collector: %w", err)
	}
	metrics, err := col.Collect(tctx)
	if err != nil {
		return fmt.Errorf("collect: %w", err)
	}

	capturedAt := time.Now().UTC()

	batchID, err := r.store.NextBatchID(ctx, t.Name)
	if err != nil {
		return fmt.Errorf("next batch id: %w", err)
	}
	if err := r.store.WriteBatch(ctx, t.Name, t.Type, metrics, capturedAt, batchID); err != nil {
		return fmt.Errorf("write batch: %w", err)
	}

	rep := report.Build(t.Name, t.Type, capturedAt, metrics,
		func(dbName, tableName string) *store.Snapshot {
			snap, _ := r.store.QueryPrev(ctx, t.Name, dbName, tableName, capturedAt)
			return snap
		},
	)
	rep.Sort(r.sortOpts)

	for _, s := range r.sinks {
		if err := s.Emit(ctx, rep); err != nil {
			return fmt.Errorf("sink emit: %w", err)
		}
	}
	return nil
}

// runTargetWithRange 处理至少指定了一个批次参数的情况。
func (r *Runner) runTargetWithRange(ctx context.Context, t *config.Target, tr TimeRange) error {
	if tr.ToBatch != nil {
		return r.runTargetHistorical(ctx, t, tr)
	}

	// 仅 --from-batch：实时采集 + WriteBatch，以指定批次替换 QueryPrev
	tctx, cancel := context.WithTimeout(ctx, t.CollectTimeout)
	defer cancel()

	col, err := newCollector(t)
	if err != nil {
		return fmt.Errorf("create collector: %w", err)
	}
	metrics, err := col.Collect(tctx)
	if err != nil {
		return fmt.Errorf("collect: %w", err)
	}

	capturedAt := time.Now().UTC()

	batchID, err := r.store.NextBatchID(ctx, t.Name)
	if err != nil {
		return fmt.Errorf("next batch id: %w", err)
	}
	if err := r.store.WriteBatch(ctx, t.Name, t.Type, metrics, capturedAt, batchID); err != nil {
		return fmt.Errorf("write batch: %w", err)
	}

	// 检查 --from-batch 是否存在
	_, fromAt, _, fromErr := r.store.QueryBatchByID(ctx, t.Name, *tr.FromBatch)
	if fromErr != nil {
		return fmt.Errorf("query from batch: %w", fromErr)
	}
	if fromAt.IsZero() {
		fmt.Printf("[WARN] target %q: --from-batch %d 不存在，delta 列将显示为 -\n", t.Name, *tr.FromBatch)
	}

	rep := report.Build(t.Name, t.Type, capturedAt, metrics,
		func(dbName, tableName string) *store.Snapshot {
			if fromAt.IsZero() {
				return nil
			}
			snap, _ := r.store.QueryAt(ctx, t.Name, dbName, tableName, fromAt)
			return snap
		},
	)
	rep.Sort(r.sortOpts)

	for _, s := range r.sinks {
		if err := s.Emit(ctx, rep); err != nil {
			return fmt.Errorf("sink emit: %w", err)
		}
	}
	return nil
}

// runTargetHistorical 处理 --to-batch 已指定的情况（纯读历史，不采集不写入）。
func (r *Runner) runTargetHistorical(ctx context.Context, t *config.Target, tr TimeRange) error {
	sourceType, toAt, metrics, err := r.store.QueryBatchByID(ctx, t.Name, *tr.ToBatch)
	if err != nil {
		return fmt.Errorf("query to batch: %w", err)
	}
	if toAt.IsZero() {
		return fmt.Errorf("--to-batch %d 不存在", *tr.ToBatch)
	}

	var prevAt time.Time
	hasPrevWarning := false

	if tr.FromBatch != nil {
		_, prevAt, _, err = r.store.QueryBatchByID(ctx, t.Name, *tr.FromBatch)
		if err != nil {
			return fmt.Errorf("query from batch: %w", err)
		}
		if prevAt.IsZero() {
			fmt.Printf("[WARN] target %q: --from-batch %d 不存在，delta 列将显示为 -\n", t.Name, *tr.FromBatch)
			hasPrevWarning = true
		}
	} else {
		// --to-batch 未搭配 --from-batch：以 toAt 的上一批为 prev
		if len(metrics) > 0 {
			m0 := metrics[0]
			prevSnap, _ := r.store.QueryPrev(ctx, t.Name, m0.DBName, m0.TableName, toAt)
			if prevSnap != nil {
				prevAt = prevSnap.CapturedAt
			}
		}
	}

	rep := report.Build(t.Name, sourceType, toAt, metrics,
		func(dbName, tableName string) *store.Snapshot {
			if hasPrevWarning || prevAt.IsZero() {
				return nil
			}
			snap, _ := r.store.QueryAt(ctx, t.Name, dbName, tableName, prevAt)
			return snap
		},
	)
	rep.Sort(r.sortOpts)

	for _, s := range r.sinks {
		if err := s.Emit(ctx, rep); err != nil {
			return fmt.Errorf("sink emit: %w", err)
		}
	}
	return nil
}

func newCollector(t *config.Target) (collector.Collector, error) {
	switch t.Type {
	case "clickhouse":
		return collector.NewCHCollector(t), nil
	case "mongodb":
		return collector.NewMongoCollector(t), nil
	case "postgres":
		return collector.NewPGCollector(t), nil
	default:
		return nil, fmt.Errorf("unknown target type %q", t.Type)
	}
}
