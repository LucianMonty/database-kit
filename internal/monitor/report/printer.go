package report

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
)

// PrinterSink 将报告格式化输出到终端。
type PrinterSink struct {
	w     io.Writer
	color bool
}

// NewPrinterSink 创建写入 stdout 的 PrinterSink。
func NewPrinterSink() *PrinterSink {
	return &PrinterSink{w: os.Stdout, color: isTTY(os.Stdout)}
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

// NewPrinterSinkWriter 创建写入指定 io.Writer 的 PrinterSink（用于测试）。
func NewPrinterSinkWriter(w io.Writer) *PrinterSink {
	return &PrinterSink{w: w}
}

// Emit 输出格式化报告。
func (p *PrinterSink) Emit(_ context.Context, r Report) error {
	// 判断是否有 MongoDB 专属列
	hasIndex := false
	hasFree := false
	hasPrev := false
	for _, row := range r.Rows {
		if row.IndexBytes != nil {
			hasIndex = true
		}
		if row.FreeBytes != nil {
			hasFree = true
		}
		if row.PrevCapturedAt != nil {
			hasPrev = true
		}
	}

	// 标题
	fmt.Fprintln(p.w, strings.Repeat("━", 80))
	fmt.Fprintf(p.w, "Target: %s [%s]\n", r.TargetName, r.SourceType)
	if hasPrev && len(r.Rows) > 0 && r.Rows[0].PrevCapturedAt != nil {
		prev := r.Rows[0].PrevCapturedAt
		elapsed := r.Rows[0].ElapsedNS
		fmt.Fprintf(p.w, "Snapshot: %s  |  Prev: %s  (%s ago)\n",
			r.CapturedAt.Format("2006-01-02 15:04:05"),
			prev.Format("2006-01-02 15:04:05"),
			fmtDuration(*elapsed),
		)
	} else {
		fmt.Fprintf(p.w, "Snapshot: %s  |  Prev: (none — first run)\n",
			r.CapturedAt.Format("2006-01-02 15:04:05"))
	}
	fmt.Fprintln(p.w, strings.Repeat("━", 80))

	// 列头
	header := fmt.Sprintf("%-20s %-20s %14s %14s %14s %14s %14s %14s",
		"DATABASE", "TABLE", "ROWS", "ΔROWS", "DISK", "ΔDISK", "RAW", "ΔRAW")
	if hasIndex {
		header += fmt.Sprintf(" %12s %12s", "INDEX", "ΔINDEX")
	}
	if hasFree {
		header += fmt.Sprintf(" %12s %12s", "FREE", "ΔFREE")
	}
	fmt.Fprintln(p.w, header)
	fmt.Fprintln(p.w, strings.Repeat("─", len(header)))

	for _, row := range r.Rows {
		var b strings.Builder
		fmt.Fprintf(&b, "%-20s %-20s %14s ",
			truncate(row.DBName, 20),
			truncate(row.TableName, 20),
			fmtInt(row.RowCount),
		)
		b.WriteString(p.colorDelta(fmtDelta(row.DeltaRowCount), row.DeltaRowCount, 14))
		fmt.Fprintf(&b, " %14s ", fmtBytes(row.DiskBytes))
		b.WriteString(p.colorDelta(fmtBytesDelta(row.DeltaDiskBytes), row.DeltaDiskBytes, 14))
		fmt.Fprintf(&b, " %14s ", fmtBytes(row.RawBytes))
		b.WriteString(p.colorDelta(fmtBytesDelta(row.DeltaRawBytes), row.DeltaRawBytes, 14))
		if hasIndex {
			fmt.Fprintf(&b, " %12s ", fmtBytesPtr(row.IndexBytes))
			b.WriteString(p.colorDelta(fmtBytesDelta(row.DeltaIndexBytes), row.DeltaIndexBytes, 12))
		}
		if hasFree {
			fmt.Fprintf(&b, " %12s ", fmtBytesPtr(row.FreeBytes))
			b.WriteString(p.colorDelta(fmtBytesDelta(row.DeltaFreeBytes), row.DeltaFreeBytes, 12))
		}
		fmt.Fprintln(p.w, b.String())
	}
	fmt.Fprintln(p.w)
	return nil
}

func truncate(s string, n int) string {
	runes := []rune(s)
	if len(runes) <= n {
		return s
	}
	half := (n - 1) / 2
	return string(runes[:half]) + "…" + string(runes[len(runes)-(n-1-half):])
}

func (p *PrinterSink) colorDelta(s string, d *int64, width int) string {
	padded := fmt.Sprintf("%*s", width, s)
	if !p.color || d == nil || *d == 0 {
		return padded
	}
	const red = "\033[31m"
	const green = "\033[32m"
	const reset = "\033[0m"
	if *d > 0 {
		return red + padded + reset
	}
	return green + padded + reset
}

func fmtInt(n int64) string {
	// 千分位格式
	prefix := ""
	if n < 0 {
		prefix = "-"
		n = -n
	}
	s := fmt.Sprintf("%d", n)
	out := make([]byte, 0, len(s)+len(s)/3)
	for i, c := range s {
		pos := len(s) - i
		if i > 0 && pos%3 == 0 {
			out = append(out, ',')
		}
		out = append(out, byte(c))
	}
	return prefix + string(out)
}

func fmtDelta(d *int64) string {
	if d == nil {
		return "-"
	}
	if *d >= 0 {
		return "+" + fmtInt(*d)
	}
	return fmtInt(*d)
}

func fmtBytes(n int64) string {
	const (
		kb = 1024
		mb = 1024 * kb
		gb = 1024 * mb
		tb = 1024 * gb
	)
	switch {
	case n >= tb:
		return fmt.Sprintf("%.2f TB", float64(n)/tb)
	case n >= gb:
		return fmt.Sprintf("%.2f GB", float64(n)/gb)
	case n >= mb:
		return fmt.Sprintf("%.2f MB", float64(n)/mb)
	case n >= kb:
		return fmt.Sprintf("%.2f KB", float64(n)/kb)
	default:
		return fmt.Sprintf("%d B", n)
	}
}

func fmtBytesPtr(p *int64) string {
	if p == nil {
		return "-"
	}
	return fmtBytes(*p)
}

func fmtBytesDelta(d *int64) string {
	if d == nil {
		return "-"
	}
	prefix := "+"
	v := *d
	if v < 0 {
		prefix = "-"
		v = -v
	}
	return prefix + fmtBytes(v)
}

func fmtDuration(d interface{ Hours() float64 }) string {
	type durationIface interface {
		Hours() float64
		Minutes() float64
		Seconds() float64
	}
	if dd, ok := d.(durationIface); ok {
		h := int(dd.Hours())
		m := int(dd.Minutes()) % 60
		s := int(dd.Seconds()) % 60
		if h > 0 {
			return fmt.Sprintf("%dh%dm%ds", h, m, s)
		}
		if m > 0 {
			return fmt.Sprintf("%dm%ds", m, s)
		}
		return fmt.Sprintf("%ds", s)
	}
	return "?"
}
