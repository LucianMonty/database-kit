package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"database-kit/internal/fieldutil"
	"database-kit/internal/monitor"
	"database-kit/internal/monitor/config"
	"database-kit/internal/monitor/report"
	"database-kit/internal/monitor/store"
	"database-kit/internal/querylog"
)

// runDaemon 启动 daemon 模式，按配置文件的 jobs 调度各任务。
// 捕获 SIGINT/SIGTERM 后优雅退出。
func runDaemon(cfg *config.Config, st *store.Store) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rawDB := st.DB()

	var storageRunner *monitor.Runner
	if cfg.Jobs.Storage.Enabled && cfg.Jobs.Storage.Interval > 0 {
		sortOpts := report.DefaultSortOptions()
		storageRunner = monitor.NewRunner(cfg, st, sortOpts, report.NewPrinterSink())
		fmt.Printf("[daemon] storage    enabled, interval=%s\n", cfg.Jobs.Storage.Interval)
	}

	var qlRunner *querylog.Runner
	if cfg.Jobs.QueryLog.Enabled && cfg.Jobs.QueryLog.Interval > 0 {
		var err error
		qlRunner, err = querylog.NewRunner(cfg, rawDB, cfg.Jobs.QueryLog.SlowMS, querylog.NewPrinterSink())
		if err != nil {
			return fmt.Errorf("init query-log runner: %w", err)
		}
		fmt.Printf("[daemon] query-log  enabled, interval=%s, slow_ms>=%d\n",
			cfg.Jobs.QueryLog.Interval, cfg.Jobs.QueryLog.SlowMS)
	}

	var fuRunner *fieldutil.Runner
	if cfg.Jobs.FieldUtil.Enabled && cfg.Jobs.FieldUtil.Interval > 0 {
		var err error
		fuRunner, err = fieldutil.NewRunner(cfg, rawDB, cfg.Jobs.FieldUtil.Sample, fieldutil.NewPrinterSink())
		if err != nil {
			return fmt.Errorf("init field-util runner: %w", err)
		}
		fmt.Printf("[daemon] field-util enabled, interval=%s\n", cfg.Jobs.FieldUtil.Interval)
	}

	if storageRunner == nil && qlRunner == nil && fuRunner == nil {
		return fmt.Errorf("no jobs enabled; set jobs.*.enabled: true in config")
	}

	fmt.Println("[daemon] started — press Ctrl+C to stop")

	var wg sync.WaitGroup

	if storageRunner != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			jobLoop(ctx, "storage", cfg.Jobs.Storage.Interval, func(jobCtx context.Context) {
				if err := storageRunner.RunWithRange(jobCtx, monitor.TimeRange{}); err != nil {
					fmt.Printf("[storage][ERROR] %v\n", err)
				}
			})
		}()
	}

	if qlRunner != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			jobLoop(ctx, "query-log", cfg.Jobs.QueryLog.Interval, func(jobCtx context.Context) {
				if err := qlRunner.Run(jobCtx, cfg.Jobs.QueryLog.Interval); err != nil {
					fmt.Printf("[query-log][ERROR] %v\n", err)
				}
			})
		}()
	}

	if fuRunner != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			jobLoop(ctx, "field-util", cfg.Jobs.FieldUtil.Interval, func(jobCtx context.Context) {
				if err := fuRunner.Run(jobCtx, cfg.Jobs.FieldUtil.Interval); err != nil {
					fmt.Printf("[field-util][ERROR] %v\n", err)
				}
			})
		}()
	}

	<-ctx.Done()
	fmt.Println("[daemon] shutting down, waiting for running jobs to finish...")
	wg.Wait()
	fmt.Println("[daemon] stopped")
	return nil
}

// jobLoop 立即执行一次 fn，然后按 interval 定时重复，直到 ctx 取消。
func jobLoop(ctx context.Context, name string, interval time.Duration, fn func(context.Context)) {
	run := func() {
		fmt.Printf("[%s] starting at %s\n", name, time.Now().Format("2006-01-02 15:04:05"))
		start := time.Now()
		fn(ctx)
		fmt.Printf("[%s] done in %s\n", name, time.Since(start).Round(time.Millisecond))
	}

	run() // 首次立即执行

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			run()
		}
	}
}
