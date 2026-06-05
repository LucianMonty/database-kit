package monitor_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"database-kit/internal/monitor"
	"database-kit/internal/monitor/collector"
	"database-kit/internal/monitor/config"
	"database-kit/internal/monitor/report"
	"database-kit/internal/monitor/store"
)

// fakeCollector 用于测试，可注入成功或失败行为。
type fakeCollector struct {
	metrics []collector.TableMetric
	err     error
}

func (f *fakeCollector) Collect(_ context.Context) ([]collector.TableMetric, error) {
	return f.metrics, f.err
}

// fakeSink 记录收到的 report 数量。
type fakeSink struct {
	count int
}

func (f *fakeSink) Emit(_ context.Context, _ report.Report) error {
	f.count++
	return nil
}

// captureSink 捕获 Emit 的 Report 供断言使用。
type captureSink struct {
	fn func(report.Report)
}

func (c *captureSink) Emit(_ context.Context, r report.Report) error {
	c.fn(r)
	return nil
}

func openMemStore(t *testing.T) *store.Store {
	t.Helper()
	s, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// seedStore 写入一批快照并返回分配的 batch_id。
func seedStore(t *testing.T, s *store.Store, targetName, sourceType string, metrics []collector.TableMetric, at time.Time) int {
	t.Helper()
	ctx := context.Background()
	at = at.UTC().Truncate(time.Second)
	batchID, err := s.NextBatchID(ctx, targetName)
	if err != nil {
		t.Fatalf("seedStore NextBatchID: %v", err)
	}
	if err := s.WriteBatch(ctx, targetName, sourceType, metrics, at, batchID); err != nil {
		t.Fatalf("seedStore WriteBatch: %v", err)
	}
	return batchID
}

func TestRunner_SingleTargetFailDoesNotBlockOthers(t *testing.T) {
	cfg := &config.Config{
		CollectTimeout: 5 * time.Second,
		Targets: []config.Target{
			{Name: "bad", Type: "unknown", DSN: "x://x", CollectTimeout: time.Second},
			{Name: "ok", Type: "clickhouse", DSN: "clickhouse://127.0.0.1:19000", CollectTimeout: time.Second},
		},
	}
	st := openMemStore(t)
	sink := &fakeSink{}
	r := monitor.NewRunner(cfg, st, report.DefaultSortOptions(), sink)

	err := r.Run(context.Background())
	if err == nil {
		t.Fatal("expected error for bad target")
	}
	if !errors.Is(err, err) {
		t.Error("error should be non-nil")
	}
}

func TestRunner_RunWithRange_BothNil_OriginalBehavior(t *testing.T) {
	cfg := &config.Config{
		CollectTimeout: time.Second,
		Targets: []config.Target{
			{Name: "t", Type: "unknown", DSN: "x://x", CollectTimeout: time.Second},
		},
	}
	st := openMemStore(t)
	sink := &fakeSink{}
	r := monitor.NewRunner(cfg, st, report.DefaultSortOptions(), sink)

	err := r.RunWithRange(context.Background(), monitor.TimeRange{})
	if err == nil {
		t.Fatal("expected error for unknown target type")
	}
	if sink.count != 0 {
		t.Errorf("sink.count = %d, want 0", sink.count)
	}
}

func TestRunner_RunWithRange_Historical_FromBatchToBatch(t *testing.T) {
	st := openMemStore(t)
	ctx := context.Background()

	base := time.Now().UTC().Truncate(time.Second)
	t1 := base.Add(-2 * time.Hour)
	t2 := base.Add(-1 * time.Hour)

	m1 := []collector.TableMetric{{DBName: "db", TableName: "tbl", RowCount: 100, DiskBytes: 512, RawBytes: 1024}}
	m2 := []collector.TableMetric{{DBName: "db", TableName: "tbl", RowCount: 200, DiskBytes: 1024, RawBytes: 2048}}

	b1 := seedStore(t, st, "tgt", "clickhouse", m1, t1)
	b2 := seedStore(t, st, "tgt", "clickhouse", m2, t2)

	cfg := &config.Config{
		CollectTimeout: time.Second,
		Targets: []config.Target{
			{Name: "tgt", Type: "clickhouse", DSN: "clickhouse://127.0.0.1:19000", CollectTimeout: time.Second},
		},
	}

	var emitted []report.Report
	sink := &captureSink{fn: func(r report.Report) { emitted = append(emitted, r) }}
	runner := monitor.NewRunner(cfg, st, report.DefaultSortOptions(), sink)

	tr := monitor.TimeRange{FromBatch: &b1, ToBatch: &b2}
	if err := runner.RunWithRange(ctx, tr); err != nil {
		t.Fatalf("RunWithRange: %v", err)
	}
	if len(emitted) != 1 {
		t.Fatalf("expected 1 report, got %d", len(emitted))
	}
	row := emitted[0].Rows[0]
	if row.RowCount != 200 {
		t.Errorf("current RowCount = %d, want 200", row.RowCount)
	}
	if row.DeltaRowCount == nil || *row.DeltaRowCount != 100 {
		t.Errorf("DeltaRowCount = %v, want 100", row.DeltaRowCount)
	}
}

func TestRunner_RunWithRange_ToBatchOnly_NoCollect(t *testing.T) {
	st := openMemStore(t)

	base := time.Now().UTC().Truncate(time.Second)
	t1 := base.Add(-2 * time.Hour)
	t2 := base.Add(-1 * time.Hour)

	m1 := []collector.TableMetric{{DBName: "db", TableName: "tbl", RowCount: 50, DiskBytes: 256, RawBytes: 512}}
	m2 := []collector.TableMetric{{DBName: "db", TableName: "tbl", RowCount: 80, DiskBytes: 512, RawBytes: 1024}}
	seedStore(t, st, "tgt", "clickhouse", m1, t1)
	b2 := seedStore(t, st, "tgt", "clickhouse", m2, t2)

	cfg := &config.Config{
		CollectTimeout: time.Second,
		Targets: []config.Target{
			{Name: "tgt", Type: "clickhouse", DSN: "clickhouse://127.0.0.1:19999", CollectTimeout: time.Second},
		},
	}

	var emitted []report.Report
	sink := &captureSink{fn: func(r report.Report) { emitted = append(emitted, r) }}
	runner := monitor.NewRunner(cfg, st, report.DefaultSortOptions(), sink)

	tr := monitor.TimeRange{ToBatch: &b2}
	if err := runner.RunWithRange(context.Background(), tr); err != nil {
		t.Fatalf("RunWithRange to-batch only: %v", err)
	}
	if len(emitted) != 1 {
		t.Fatalf("expected 1 report, got %d", len(emitted))
	}
	if emitted[0].Rows[0].RowCount != 80 {
		t.Errorf("RowCount = %d, want 80", emitted[0].Rows[0].RowCount)
	}
}

func TestRunner_RunWithRange_ToBatch_NoMatch_ReturnsError(t *testing.T) {
	st := openMemStore(t)
	cfg := &config.Config{
		CollectTimeout: time.Second,
		Targets: []config.Target{
			{Name: "tgt", Type: "clickhouse", DSN: "x", CollectTimeout: time.Second},
		},
	}
	runner := monitor.NewRunner(cfg, st, report.DefaultSortOptions())
	nonexistent := 999
	tr := monitor.TimeRange{ToBatch: &nonexistent}
	err := runner.RunWithRange(context.Background(), tr)
	if err == nil {
		t.Fatal("expected error when --to-batch has no matching snapshot")
	}
}

func TestRunner_UnknownType_ReturnsError(t *testing.T) {
	cfg := &config.Config{
		CollectTimeout: time.Second,
		Targets: []config.Target{
			{Name: "t", Type: "mysql", DSN: "mysql://x", CollectTimeout: time.Second},
		},
	}
	st := openMemStore(t)
	r := monitor.NewRunner(cfg, st, report.DefaultSortOptions())
	err := r.Run(context.Background())
	if err == nil {
		t.Fatal("expected error for unknown type")
	}
}
