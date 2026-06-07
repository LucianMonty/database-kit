package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"database-kit/internal/monitor/config"
	"database-kit/internal/optimize"
)

func runOptimize(ctx context.Context, cfg *config.Config, targetFilter, dbFilter string, yes bool) error {
	var dbNames []string
	for _, d := range strings.Split(dbFilter, ",") {
		if s := strings.TrimSpace(d); s != "" {
			dbNames = append(dbNames, s)
		}
	}

	found := false
	var firstErr error
	for i := range cfg.Targets {
		t := &cfg.Targets[i]
		if targetFilter != "" && t.Name != targetFilter {
			continue
		}
		found = true
		if err := runOptimizeTarget(ctx, t, dbNames, yes); err != nil {
			fmt.Fprintf(os.Stderr, "target %q: %v\n", t.Name, err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}

	if !found {
		if targetFilter != "" {
			return fmt.Errorf("target %q not found in config", targetFilter)
		}
		fmt.Println("没有可用的 target")
	}
	return firstErr
}

func runOptimizeTarget(ctx context.Context, t *config.Target, dbNames []string, yes bool) error {
	fmt.Println(strings.Repeat("━", 80))
	fmt.Printf("Target: %s [%s]\n", t.Name, t.Type)

	var opt optimize.Optimizer
	var cleanup func()
	var err error

	switch t.Type {
	case "clickhouse":
		var o *optimize.CHOptimizer
		o, cleanup, err = optimize.NewCHOptimizer(ctx, t)
		opt = o
	case "mongodb":
		var o *optimize.MongoOptimizer
		o, cleanup, err = optimize.NewMongoOptimizer(ctx, t)
		opt = o
	case "postgres":
		var o *optimize.PGOptimizer
		o, cleanup, err = optimize.NewPGOptimizer(ctx, t)
		opt = o
	default:
		return fmt.Errorf("unsupported type %q", t.Type)
	}
	if err != nil {
		return err
	}
	defer cleanup()

	tables, err := opt.Tables(ctx, dbNames)
	if err != nil {
		return err
	}
	if len(tables) == 0 {
		fmt.Println("没有符合条件的表")
		return nil
	}

	fmt.Printf("将优化以下 %d 个表:\n", len(tables))
	for _, tb := range tables {
		fmt.Printf("  %s.%s\n", tb[0], tb[1])
	}

	if !yes {
		fmt.Print("\n继续执行? [y/N]: ")
		scanner := bufio.NewScanner(os.Stdin)
		scanner.Scan()
		ans := strings.ToLower(strings.TrimSpace(scanner.Text()))
		if ans != "y" && ans != "yes" {
			fmt.Println("已取消")
			return nil
		}
	}
	fmt.Println()

	const colW = 28
	fmt.Printf("%-*s  %-*s  %10s  %s\n", colW, "DATABASE", colW, "TABLE", "耗时", "状态")
	fmt.Println(strings.Repeat("─", colW*2+28))

	for _, tb := range tables {
		db, table := tb[0], tb[1]
		prefix := fmt.Sprintf("%-*s  %-*s", colW, truncStr(db, colW), colW, truncStr(table, colW))
		fmt.Printf("%s  %10s  running...\r", prefix, "")
		dur, optErr := opt.Optimize(ctx, db, table)
		durStr := dur.Round(time.Millisecond).String()
		if optErr != nil {
			fmt.Printf("%s  %10s  FAILED\n", prefix, durStr)
			fmt.Printf("  └─ %v\n", optErr)
		} else {
			fmt.Printf("%s  %10s  OK\n", prefix, durStr)
		}
	}
	return nil
}

func truncStr(s string, n int) string {
	runes := []rune(s)
	if len(runes) <= n {
		return s
	}
	half := (n - 1) / 2
	return string(runes[:half]) + "…" + string(runes[len(runes)-(n-1-half):])
}
