package report

import (
	"sort"
	"time"

	"database-kit/internal/monitor/collector"
	"database-kit/internal/monitor/store"
)

// SortField 指定排序字段。
type SortField string

const (
	SortByRawBytes   SortField = "raw_bytes"
	SortByDiskBytes  SortField = "disk_bytes"
	SortByRowCount   SortField = "row_count"
	SortByIndexBytes SortField = "index_bytes"
	SortByFreeBytes  SortField = "free_bytes"
	SortByDBName     SortField = "db_name"
	SortByTableName  SortField = "table_name"
)

// ValidSortFields 列出所有合法的排序字段，用于校验和帮助文本。
var ValidSortFields = []SortField{
	SortByRawBytes, SortByDiskBytes, SortByRowCount,
	SortByIndexBytes, SortByFreeBytes, SortByDBName, SortByTableName,
}

// SortOrder 指定排序方向。
type SortOrder string

const (
	SortDesc SortOrder = "desc"
	SortAsc  SortOrder = "asc"
)

// SortOptions 封装排序配置。
type SortOptions struct {
	By    SortField
	Order SortOrder
}

// DefaultSortOptions 返回默认排序配置（raw_bytes 降序）。
func DefaultSortOptions() SortOptions {
	return SortOptions{By: SortByRawBytes, Order: SortDesc}
}

// Report 包含一次采集的完整报告数据。
type Report struct {
	TargetName string      `json:"target_name"`
	SourceType string      `json:"source_type"`
	CapturedAt time.Time   `json:"captured_at"`
	Rows       []ReportRow `json:"rows"`
}

// ReportRow 是单张表的当前值与 diff 信息。
// Delta* 为 nil 表示无历史数据（首次运行）。
type ReportRow struct {
	DBName    string `json:"db_name"`
	TableName string `json:"table_name"`

	RowCount   int64  `json:"row_count"`
	DiskBytes  int64  `json:"disk_bytes"`
	RawBytes   int64  `json:"raw_bytes"`
	IndexBytes *int64 `json:"index_bytes"` // nil = 数据源不支持
	FreeBytes  *int64 `json:"free_bytes"`  // nil = 数据源不支持或 MongoDB < 4.4

	DeltaRowCount   *int64 `json:"delta_row_count,omitempty"`
	DeltaDiskBytes  *int64 `json:"delta_disk_bytes,omitempty"`
	DeltaRawBytes   *int64 `json:"delta_raw_bytes,omitempty"`
	DeltaIndexBytes *int64 `json:"delta_index_bytes,omitempty"`
	DeltaFreeBytes  *int64 `json:"delta_free_bytes,omitempty"`

	PrevCapturedAt *time.Time     `json:"prev_captured_at,omitempty"`
	ElapsedNS      *time.Duration `json:"elapsed_ns,omitempty"`
}

// Build 将当前指标与上次快照合并为 Report。
// prevFn 根据 dbName + tableName 返回上次快照（无则返回 nil）。
func Build(
	targetName, sourceType string,
	capturedAt time.Time,
	metrics []collector.TableMetric,
	prevFn func(dbName, tableName string) *store.Snapshot,
) Report {
	rows := make([]ReportRow, 0, len(metrics))
	for _, m := range metrics {
		row := ReportRow{
			DBName:     m.DBName,
			TableName:  m.TableName,
			RowCount:   m.RowCount,
			DiskBytes:  m.DiskBytes,
			RawBytes:   m.RawBytes,
			IndexBytes: m.IndexBytes,
			FreeBytes:  m.FreeBytes,
		}
		if prev := prevFn(m.DBName, m.TableName); prev != nil {
			dr := m.RowCount - prev.RowCount
			dd := m.DiskBytes - prev.DiskBytes
			dRaw := m.RawBytes - prev.RawBytes
			row.DeltaRowCount = &dr
			row.DeltaDiskBytes = &dd
			row.DeltaRawBytes = &dRaw

			if m.IndexBytes != nil && prev.IndexBytes != nil {
				di := *m.IndexBytes - *prev.IndexBytes
				row.DeltaIndexBytes = &di
			}
			if m.FreeBytes != nil && prev.FreeBytes != nil {
				df := *m.FreeBytes - *prev.FreeBytes
				row.DeltaFreeBytes = &df
			}

			t := prev.CapturedAt
			row.PrevCapturedAt = &t
			elapsed := capturedAt.Sub(prev.CapturedAt)
			row.ElapsedNS = &elapsed
		}
		rows = append(rows, row)
	}
	return Report{
		TargetName: targetName,
		SourceType: sourceType,
		CapturedAt: capturedAt,
		Rows:       rows,
	}
}

// Sort 按 opts 指定的字段和方向对 Rows 排序。nil 指针字段视为 0。
func (r *Report) Sort(opts SortOptions) {
	derefOrZero := func(p *int64) int64 {
		if p == nil {
			return 0
		}
		return *p
	}

	less := func(i, j int) bool {
		a, b := r.Rows[i], r.Rows[j]
		var cmp int
		switch opts.By {
		case SortByDiskBytes:
			cmp = cmpInt64(a.DiskBytes, b.DiskBytes)
		case SortByRowCount:
			cmp = cmpInt64(a.RowCount, b.RowCount)
		case SortByIndexBytes:
			cmp = cmpInt64(derefOrZero(a.IndexBytes), derefOrZero(b.IndexBytes))
		case SortByFreeBytes:
			cmp = cmpInt64(derefOrZero(a.FreeBytes), derefOrZero(b.FreeBytes))
		case SortByDBName:
			cmp = cmpString(a.DBName, b.DBName)
		case SortByTableName:
			cmp = cmpString(a.TableName, b.TableName)
		default: // SortByRawBytes
			cmp = cmpInt64(a.RawBytes, b.RawBytes)
		}
		if opts.Order == SortAsc {
			return cmp < 0
		}
		return cmp > 0
	}

	sort.Slice(r.Rows, less)
}

func cmpInt64(a, b int64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func cmpString(a, b string) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}
