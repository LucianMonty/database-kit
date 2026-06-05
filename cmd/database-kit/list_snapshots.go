package main

import (
	"context"
	"fmt"
	"strings"

	"database-kit/internal/monitor/config"
	"database-kit/internal/monitor/store"
)

// runListSnapshots 列出 SQLite 中已存储的所有快照批次，按 target 分组输出。
// 若 targetFilter 非空，则仅输出该 target 的数据。
func runListSnapshots(ctx context.Context, cfg *config.Config, st *store.Store, targetFilter string) error {
	printed := false
	for i := range cfg.Targets {
		t := &cfg.Targets[i]
		if targetFilter != "" && t.Name != targetFilter {
			continue
		}

		entries, err := st.ListSnapshotTimes(ctx, t.Name)
		if err != nil {
			return fmt.Errorf("list snapshots for %q: %w", t.Name, err)
		}

		fmt.Println(strings.Repeat("━", 70))
		fmt.Printf("Target: %s [%s]\n", t.Name, t.Type)
		fmt.Println(strings.Repeat("─", 70))

		if len(entries) == 0 {
			fmt.Println("  暂无快照数据")
		} else {
			fmt.Printf("  %-8s  %-26s  %s\n", "BATCH", "时间点 (UTC)", "表记录数")
			fmt.Printf("  %-8s  %-26s  %s\n", strings.Repeat("-", 7), strings.Repeat("-", 25), strings.Repeat("-", 8))
			for _, e := range entries {
				batchStr := "(legacy)"
				if e.BatchID != nil {
					batchStr = fmt.Sprintf("%d", *e.BatchID)
				}
				fmt.Printf("  %-8s  %-26s  %d\n",
					batchStr,
					e.CapturedAt.UTC().Format("2006-01-02 15:04:05"),
					e.Count,
				)
			}
		}
		fmt.Println()
		printed = true
	}

	if !printed {
		if targetFilter != "" {
			fmt.Printf("未找到 target %q，请检查配置文件中的 target 名称。\n", targetFilter)
		} else {
			fmt.Println("暂无快照数据")
		}
	}
	return nil
}
