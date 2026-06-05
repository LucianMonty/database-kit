package querylog

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
	"unicode/utf8"
)

// Report 包含一次查询日志采集的完整报告数据。
type Report struct {
	TargetName  string
	SourceType  string
	CollectedAt time.Time
	Since       time.Time
	SlowMS      int64
	Entries     []QueryEntry
}

// Sink 是查询日志报告的输出接口。
type Sink interface {
	Emit(ctx context.Context, r Report) error
}

// buildReport 构建查询日志报告。
func buildReport(targetName, sourceType string, collectedAt, since time.Time, slowMS int64, entries []QueryEntry) Report {
	return Report{
		TargetName:  targetName,
		SourceType:  sourceType,
		CollectedAt: collectedAt,
		Since:       since,
		SlowMS:      slowMS,
		Entries:     entries,
	}
}

// PrinterSink 将查询日志报告格式化输出到终端。
type PrinterSink struct {
	w io.Writer
}

// NewPrinterSink 创建写入 stdout 的 PrinterSink。
func NewPrinterSink() *PrinterSink { return &PrinterSink{w: os.Stdout} }

// NewPrinterSinkWriter 创建写入指定 io.Writer 的 PrinterSink（用于测试）。
func NewPrinterSinkWriter(w io.Writer) *PrinterSink { return &PrinterSink{w: w} }

// Emit 输出格式化的查询日志报告。
func (p *PrinterSink) Emit(_ context.Context, r Report) error {
	fmt.Fprintln(p.w, strings.Repeat("━", 90))
	fmt.Fprintf(p.w, "Target: %s [%s] — Query Log\n", r.TargetName, r.SourceType)
	fmt.Fprintf(p.w, "Collected: %s  |  Window: %s ~ %s  |  SlowMS: >=%dms  |  Count: %d\n",
		r.CollectedAt.Format("2006-01-02 15:04:05"),
		r.Since.Format("2006-01-02 15:04:05"),
		r.CollectedAt.Format("2006-01-02 15:04:05"),
		r.SlowMS,
		len(r.Entries),
	)
	fmt.Fprintln(p.w, strings.Repeat("━", 90))

	if len(r.Entries) == 0 {
		fmt.Fprintln(p.w, "  (no queries matched in this window)")
		fmt.Fprintln(p.w)
		return nil
	}

	const durW, dbW, tblW, rowW, bytW, queryW = 12, 16, 22, 10, 10, 32
	header := fmt.Sprintf("%-*s  %-*s  %-*s  %*s  %*s  %-*s",
		durW, "DURATION(ms)", dbW, "DATABASE", tblW, "TABLE/NS",
		rowW, "READ_ROWS", bytW, "READ_BYTES",
		queryW, "QUERY (truncated)")
	fmt.Fprintln(p.w, header)
	fmt.Fprintln(p.w, strings.Repeat("─", len(header)))

	for _, e := range r.Entries {
		errMark := ""
		if e.IsError {
			errMark = " !"
		}
		fmt.Fprintf(p.w, "%-*s  %-*s  %-*s  %*s  %*s  %-*s%s\n",
			durW, fmt.Sprintf("%d", e.DurationMS),
			dbW, truncRune(e.DBName, dbW),
			tblW, truncRune(e.TableNames, tblW),
			rowW, fmtQLInt(e.ReadRows),
			bytW, fmtQLBytes(e.ReadBytes),
			queryW, truncRune(singleLine(e.QueryText), queryW),
			errMark,
		)
	}
	fmt.Fprintln(p.w)
	return nil
}

func truncRune(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	runes := []rune(s)
	return string(runes[:n-1]) + "…"
}

func singleLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func fmtQLInt(n int64) string {
	if n == 0 {
		return "-"
	}
	return fmt.Sprintf("%d", n)
}

func fmtQLBytes(n int64) string {
	const (
		kb = 1024
		mb = 1024 * kb
		gb = 1024 * mb
	)
	if n == 0 {
		return "-"
	}
	switch {
	case n >= gb:
		return fmt.Sprintf("%.1fGB", float64(n)/gb)
	case n >= mb:
		return fmt.Sprintf("%.1fMB", float64(n)/mb)
	case n >= kb:
		return fmt.Sprintf("%.1fKB", float64(n)/kb)
	default:
		return fmt.Sprintf("%dB", n)
	}
}
