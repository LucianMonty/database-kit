package report_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"database-kit/internal/monitor/collector"
	"database-kit/internal/monitor/report"
	"database-kit/internal/monitor/store"
)

// 编译期断言：*PrinterSink 实现了 Sink 接口。
var _ report.Sink = (*report.PrinterSink)(nil)

var baseTime = time.Date(2026, 4, 21, 10, 0, 0, 0, time.UTC)

func makeMetric(rows, disk, raw int64) collector.TableMetric {
	return collector.TableMetric{
		DBName: "mydb", TableName: "users",
		RowCount: rows, DiskBytes: disk, RawBytes: raw,
	}
}

func makeSnapshot(rows, disk, raw int64, at time.Time) *store.Snapshot {
	return &store.Snapshot{
		RowCount: rows, DiskBytes: disk, RawBytes: raw,
		CapturedAt: at,
	}
}

func TestBuild_WithPrev(t *testing.T) {
	prevAt := baseTime.Add(-1 * time.Hour)
	prev := makeSnapshot(1000, 512, 1024, prevAt)

	r := report.Build("target", "clickhouse", baseTime,
		[]collector.TableMetric{makeMetric(1100, 600, 1200)},
		func(_, _ string) *store.Snapshot { return prev },
	)

	if len(r.Rows) != 1 {
		t.Fatalf("rows count = %d, want 1", len(r.Rows))
	}
	row := r.Rows[0]
	if row.DeltaRowCount == nil || *row.DeltaRowCount != 100 {
		t.Errorf("DeltaRowCount = %v, want 100", row.DeltaRowCount)
	}
	if row.DeltaDiskBytes == nil || *row.DeltaDiskBytes != 88 {
		t.Errorf("DeltaDiskBytes = %v, want 88", row.DeltaDiskBytes)
	}
	if row.ElapsedNS == nil || *row.ElapsedNS != time.Hour {
		t.Errorf("Elapsed = %v, want 1h", row.ElapsedNS)
	}
}

func TestBuild_NoPrev(t *testing.T) {
	r := report.Build("target", "clickhouse", baseTime,
		[]collector.TableMetric{makeMetric(1000, 512, 1024)},
		func(_, _ string) *store.Snapshot { return nil },
	)
	row := r.Rows[0]
	if row.DeltaRowCount != nil {
		t.Error("DeltaRowCount should be nil for first run")
	}
	if row.ElapsedNS != nil {
		t.Error("Elapsed should be nil for first run")
	}
}

func TestPrinterSink_NilIndexColumns_NotRendered(t *testing.T) {
	// ClickHouse: IndexBytes nil → INDEX 列不应出现
	r := report.Build("prod-ch", "clickhouse", baseTime,
		[]collector.TableMetric{makeMetric(1000, 512, 1024)},
		func(_, _ string) *store.Snapshot { return nil },
	)

	var buf bytes.Buffer
	sink := report.NewPrinterSinkWriter(&buf)
	if err := sink.Emit(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if strings.Contains(out, "INDEX") {
		t.Error("INDEX column should not appear for ClickHouse reports")
	}
}

func TestPrinterSink_FirstRun_DeltaDash(t *testing.T) {
	r := report.Build("target", "mongodb", baseTime,
		[]collector.TableMetric{makeMetric(500, 256, 512)},
		func(_, _ string) *store.Snapshot { return nil },
	)
	var buf bytes.Buffer
	sink := report.NewPrinterSinkWriter(&buf)
	_ = sink.Emit(context.Background(), r)
	out := buf.String()
	if !strings.Contains(out, "first run") && !strings.Contains(out, "-") {
		t.Error("first run output should indicate no previous data")
	}
}

// ---- Sort 测试 ----

func buildReport(metrics []collector.TableMetric) report.Report {
	return report.Build("t", "clickhouse", baseTime, metrics,
		func(_, _ string) *store.Snapshot { return nil },
	)
}

func rowNames(r report.Report) []string {
	names := make([]string, len(r.Rows))
	for i, row := range r.Rows {
		names[i] = row.TableName
	}
	return names
}

func TestSort_RawBytes_Desc(t *testing.T) {
	metrics := []collector.TableMetric{
		{DBName: "db", TableName: "small", RawBytes: 100},
		{DBName: "db", TableName: "large", RawBytes: 500},
		{DBName: "db", TableName: "medium", RawBytes: 300},
	}
	r := buildReport(metrics)
	r.Sort(report.SortOptions{By: report.SortByRawBytes, Order: report.SortDesc})
	got := rowNames(r)
	want := []string{"large", "medium", "small"}
	for i, w := range want {
		if got[i] != w {
			t.Errorf("pos %d: got %q, want %q", i, got[i], w)
		}
	}
}

func TestSort_RawBytes_Asc(t *testing.T) {
	metrics := []collector.TableMetric{
		{DBName: "db", TableName: "small", RawBytes: 100},
		{DBName: "db", TableName: "large", RawBytes: 500},
		{DBName: "db", TableName: "medium", RawBytes: 300},
	}
	r := buildReport(metrics)
	r.Sort(report.SortOptions{By: report.SortByRawBytes, Order: report.SortAsc})
	got := rowNames(r)
	want := []string{"small", "medium", "large"}
	for i, w := range want {
		if got[i] != w {
			t.Errorf("pos %d: got %q, want %q", i, got[i], w)
		}
	}
}

func TestSort_DiskBytes_Desc(t *testing.T) {
	metrics := []collector.TableMetric{
		{DBName: "db", TableName: "a", DiskBytes: 200},
		{DBName: "db", TableName: "b", DiskBytes: 800},
		{DBName: "db", TableName: "c", DiskBytes: 50},
	}
	r := buildReport(metrics)
	r.Sort(report.SortOptions{By: report.SortByDiskBytes, Order: report.SortDesc})
	got := rowNames(r)
	want := []string{"b", "a", "c"}
	for i, w := range want {
		if got[i] != w {
			t.Errorf("pos %d: got %q, want %q", i, got[i], w)
		}
	}
}

func TestSort_RowCount_Desc(t *testing.T) {
	metrics := []collector.TableMetric{
		{DBName: "db", TableName: "x", RowCount: 10},
		{DBName: "db", TableName: "y", RowCount: 1000},
		{DBName: "db", TableName: "z", RowCount: 100},
	}
	r := buildReport(metrics)
	r.Sort(report.SortOptions{By: report.SortByRowCount, Order: report.SortDesc})
	got := rowNames(r)
	want := []string{"y", "z", "x"}
	for i, w := range want {
		if got[i] != w {
			t.Errorf("pos %d: got %q, want %q", i, got[i], w)
		}
	}
}

func TestSort_TableName_Asc(t *testing.T) {
	metrics := []collector.TableMetric{
		{DBName: "db", TableName: "zebra"},
		{DBName: "db", TableName: "apple"},
		{DBName: "db", TableName: "mango"},
	}
	r := buildReport(metrics)
	r.Sort(report.SortOptions{By: report.SortByTableName, Order: report.SortAsc})
	got := rowNames(r)
	want := []string{"apple", "mango", "zebra"}
	for i, w := range want {
		if got[i] != w {
			t.Errorf("pos %d: got %q, want %q", i, got[i], w)
		}
	}
}

func TestValidSortFields_NotEmpty(t *testing.T) {
	// 确保 ValidSortFields 枚举非空，且包含默认字段 raw_bytes。
	if len(report.ValidSortFields) == 0 {
		t.Fatal("ValidSortFields must not be empty")
	}
	found := false
	for _, f := range report.ValidSortFields {
		if f == report.SortByRawBytes {
			found = true
			break
		}
	}
	if !found {
		t.Error("ValidSortFields must include SortByRawBytes (the default)")
	}
}

func TestSort_IndexBytes_NilAsZero_Desc(t *testing.T) {
	idx200 := int64(200)
	metrics := []collector.TableMetric{
		{DBName: "db", TableName: "has-index", IndexBytes: &idx200},
		{DBName: "db", TableName: "no-index"}, // IndexBytes = nil → 0
	}
	r := buildReport(metrics)
	r.Sort(report.SortOptions{By: report.SortByIndexBytes, Order: report.SortDesc})
	got := rowNames(r)
	if got[0] != "has-index" {
		t.Errorf("pos 0: got %q, want has-index", got[0])
	}
	if got[1] != "no-index" {
		t.Errorf("pos 1: got %q, want no-index", got[1])
	}
}
