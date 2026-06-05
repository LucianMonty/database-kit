package fieldutil

import (
	"context"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// Report 包含一次字段利用率分析的完整报告数据。
type Report struct {
	TargetName string
	SourceType string
	CapturedAt time.Time
	Since      time.Time
	Stats      []FieldStat
}

// Sink 是字段利用率报告的输出接口。
type Sink interface {
	Emit(ctx context.Context, r Report) error
}

// buildReport 构建字段利用率报告，按利用率升序排列（最低利用率优先展示）。
func buildReport(targetName, sourceType string, capturedAt, since time.Time, stats []FieldStat) Report {
	sorted := make([]FieldStat, len(stats))
	copy(sorted, stats)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].UtilRate != sorted[j].UtilRate {
			return sorted[i].UtilRate < sorted[j].UtilRate
		}
		if sorted[i].DBName != sorted[j].DBName {
			return sorted[i].DBName < sorted[j].DBName
		}
		if sorted[i].TableName != sorted[j].TableName {
			return sorted[i].TableName < sorted[j].TableName
		}
		return sorted[i].FieldName < sorted[j].FieldName
	})
	return Report{
		TargetName: targetName,
		SourceType: sourceType,
		CapturedAt: capturedAt,
		Since:      since,
		Stats:      sorted,
	}
}

// PrinterSink 将字段利用率报告格式化输出到终端。
type PrinterSink struct {
	w     io.Writer
	color bool
}

// NewPrinterSink 创建写入 stdout 的 PrinterSink。
func NewPrinterSink() *PrinterSink {
	return &PrinterSink{w: os.Stdout, color: isTTY(os.Stdout)}
}

// NewPrinterSinkWriter 创建写入指定 io.Writer 的 PrinterSink（用于测试）。
func NewPrinterSinkWriter(w io.Writer) *PrinterSink {
	return &PrinterSink{w: w}
}

func isTTY(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return fi.Mode()&os.ModeCharDevice != 0
}

// Emit 输出格式化的字段利用率报告。
func (p *PrinterSink) Emit(_ context.Context, r Report) error {
	fmt.Fprintln(p.w, strings.Repeat("━", 100))
	fmt.Fprintf(p.w, "Target: %s [%s] — Field Utilization\n", r.TargetName, r.SourceType)
	fmt.Fprintf(p.w, "Captured: %s  |  Window: since %s  |  Fields: %d\n",
		r.CapturedAt.Format("2006-01-02 15:04:05"),
		r.Since.Format("2006-01-02 15:04:05"),
		len(r.Stats),
	)
	fmt.Fprintln(p.w, strings.Repeat("━", 100))

	if len(r.Stats) == 0 {
		fmt.Fprintln(p.w, "  (no fields analyzed)")
		fmt.Fprintln(p.w)
		return nil
	}

	const dbW, tblW, fieldW, typeW = 18, 20, 22, 24
	header := fmt.Sprintf("%-*s  %-*s  %-*s  %-*s  %8s  %10s  %10s  %8s",
		dbW, "DATABASE", tblW, "TABLE", fieldW, "FIELD", typeW, "TYPE",
		"TOTAL", "NULL/MISS", "EMPTY", "UTIL%")
	fmt.Fprintln(p.w, header)
	fmt.Fprintln(p.w, strings.Repeat("─", len(header)))

	for _, st := range r.Stats {
		utilStr := fmt.Sprintf("%.1f%%", st.UtilRate*100)
		line := fmt.Sprintf("%-*s  %-*s  %-*s  %-*s  %8d  %10d  %10d  %8s",
			dbW, fuTrunc(st.DBName, dbW),
			tblW, fuTrunc(st.TableName, tblW),
			fieldW, fuTrunc(st.FieldName, fieldW),
			typeW, fuTrunc(st.FieldType, typeW),
			st.TotalCount, st.NullCount, st.EmptyCount,
			utilStr,
		)
		if p.color {
			line = colorUtil(line, st.UtilRate)
		}
		fmt.Fprintln(p.w, line)
	}
	fmt.Fprintln(p.w)
	return nil
}

func colorUtil(line string, rate float64) string {
	const (
		red    = "\033[31m"
		yellow = "\033[33m"
		reset  = "\033[0m"
	)
	switch {
	case rate < 0.5:
		return red + line + reset
	case rate < 0.8:
		return yellow + line + reset
	default:
		return line
	}
}

func fuTrunc(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	runes := []rune(s)
	return string(runes[:n-1]) + "…"
}
