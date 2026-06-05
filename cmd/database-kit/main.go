package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	monitor "database-kit/internal/monitor"
	"database-kit/internal/monitor/config"
	"database-kit/internal/monitor/report"
	"database-kit/internal/monitor/store"
)

func main() {
	configPath := flag.String("config", "", "path to monitor config YAML file")
	sortBy := flag.String("sort-by", string(report.SortByRawBytes),
		"sort field: raw_bytes, disk_bytes, row_count, index_bytes, free_bytes, db_name, table_name")
	sortOrder := flag.String("sort-order", string(report.SortDesc),
		"sort direction: desc, asc")
	fromBatch := flag.Int("from-batch", 0,
		"baseline batch number for trend comparison (from list-snapshots output)")
	toBatch := flag.Int("to-batch", 0,
		"target batch number for comparison; omit to use realtime data")
	targetFilter := flag.String("target", "",
		"filter by target name")
	database := flag.String("database", "",
		"comma-separated database names to optimize (used with optimize subcommand)")
	yes := flag.Bool("yes", false,
		"skip confirmation prompt (used with optimize subcommand)")
	flag.Parse()

	if *configPath == "" {
		printUsage()
		os.Exit(1)
	}

	sortOpts, err := parseSortOptions(*sortBy, *sortOrder)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading config: %v\n", err)
		os.Exit(1)
	}

	st, err := store.Open(cfg.SQLite.Path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error opening store: %v\n", err)
		os.Exit(1)
	}
	defer st.Close()

	ctx := context.Background()

	// 子命令分派
	args := flag.Args()
	if len(args) > 0 {
		switch args[0] {
		case "list-snapshots":
			if err := runListSnapshots(ctx, cfg, st, *targetFilter); err != nil {
				fmt.Fprintf(os.Stderr, "Error: %v\n", err)
				os.Exit(1)
			}
			return
		case "optimize":
			if err := runOptimize(ctx, cfg, *targetFilter, *database, *yes); err != nil {
				fmt.Fprintf(os.Stderr, "Error: %v\n", err)
				os.Exit(1)
			}
			return
		case "daemon":
			if err := runDaemon(cfg, st); err != nil {
				fmt.Fprintf(os.Stderr, "Error: %v\n", err)
				os.Exit(1)
			}
			return
		}
	}

	tr := parseBatchRange(*fromBatch, *toBatch)

	runner := monitor.NewRunner(cfg, st, sortOpts, report.NewPrinterSink())
	if err := runner.RunWithRange(ctx, tr); err != nil {
		fmt.Fprintf(os.Stderr, "Monitor run completed with errors: %v\n", err)
		os.Exit(1)
	}
}

// parseBatchRange 将 0 值（未指定）转为 nil 指针。
func parseBatchRange(fromBatch, toBatch int) monitor.TimeRange {
	var tr monitor.TimeRange
	if fromBatch > 0 {
		tr.FromBatch = &fromBatch
	}
	if toBatch > 0 {
		tr.ToBatch = &toBatch
	}
	return tr
}

func parseSortOptions(by, order string) (report.SortOptions, error) {
	field := report.SortField(by)
	valid := false
	for _, f := range report.ValidSortFields {
		if field == f {
			valid = true
			break
		}
	}
	if !valid {
		return report.SortOptions{}, fmt.Errorf("invalid --sort-by %q: valid values are raw_bytes, disk_bytes, row_count, index_bytes, free_bytes, db_name, table_name", by)
	}

	switch report.SortOrder(order) {
	case report.SortDesc, report.SortAsc:
	default:
		return report.SortOptions{}, fmt.Errorf("invalid --sort-order %q: valid values are desc, asc", order)
	}

	return report.SortOptions{By: field, Order: report.SortOrder(order)}, nil
}

func printUsage() {
	fmt.Fprintln(os.Stderr, "Usage: database-kit --config <path> [subcommand] [options]")
	fmt.Fprintln(os.Stderr)
	fmt.Fprintln(os.Stderr, "Subcommands:")
	fmt.Fprintln(os.Stderr, "  list-snapshots    List stored snapshot batches grouped by target")
	fmt.Fprintln(os.Stderr, "  optimize          Run native space-reclaim/optimize on database tables")
	fmt.Fprintln(os.Stderr, "  daemon            Run as a daemon, scheduling jobs per config (jobs.*)")
	fmt.Fprintln(os.Stderr)
	fmt.Fprintln(os.Stderr, "Options:")
	fmt.Fprintln(os.Stderr, "  --config <path>      Path to monitor config YAML file (required)")
	fmt.Fprintln(os.Stderr, "  --sort-by            Sort field: raw_bytes|disk_bytes|row_count|index_bytes|free_bytes|db_name|table_name (default: raw_bytes)")
	fmt.Fprintln(os.Stderr, "  --sort-order         Sort direction: desc|asc (default: desc)")
	fmt.Fprintln(os.Stderr, "  --from-batch <int>   Baseline batch number for trend comparison (see list-snapshots)")
	fmt.Fprintln(os.Stderr, "  --to-batch <int>     Target batch number; omit to use realtime data")
	fmt.Fprintln(os.Stderr, "  --target <name>      Filter by target name")
	fmt.Fprintln(os.Stderr, "  --database <names>   Comma-separated database names to optimize (optimize only)")
	fmt.Fprintln(os.Stderr, "  --yes                Skip confirmation prompt (optimize only)")
	fmt.Fprintln(os.Stderr)
	fmt.Fprintln(os.Stderr, "Examples:")
	fmt.Fprintln(os.Stderr, "  database-kit --config monitor.yaml")
	fmt.Fprintln(os.Stderr, "  database-kit --config monitor.yaml list-snapshots")
	fmt.Fprintln(os.Stderr, "  database-kit --config monitor.yaml --from-batch 1")
	fmt.Fprintln(os.Stderr, "  database-kit --config monitor.yaml --from-batch 1 --to-batch 3")
	fmt.Fprintln(os.Stderr, "  database-kit --config monitor.yaml optimize --target prod --database mydb")
	fmt.Fprintln(os.Stderr, "  database-kit --config monitor.yaml optimize --yes")
}
