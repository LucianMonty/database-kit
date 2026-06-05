package querylog

import (
	"context"
	"fmt"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"

	"database-kit/internal/monitor/config"
)

// CHCollector 从 ClickHouse system.query_log 采集慢查询记录。
type CHCollector struct {
	target *config.Target
}

// NewCHCollector 创建 ClickHouse 查询日志采集器。
func NewCHCollector(target *config.Target) *CHCollector {
	return &CHCollector{target: target}
}

func (c *CHCollector) Collect(ctx context.Context, since time.Time, slowMS int64) ([]QueryEntry, error) {
	opts, err := ch.ParseDSN(c.target.DSN)
	if err != nil {
		return nil, fmt.Errorf("clickhouse parse dsn: %w", err)
	}
	conn, err := ch.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("clickhouse open: %w", err)
	}
	defer conn.Close()

	// type: 2=QueryFinish, 3=ExceptionBeforeStart, 4=ExceptionWhileProcessing
	rows, err := conn.Query(ctx, `
SELECT
    query_start_time,
    query_duration_ms,
    databases[1]                       AS db_name,
    arrayStringConcat(tables, ',')     AS table_names,
    query,
    read_rows,
    read_bytes,
    memory_usage,
    type IN (3, 4)                     AS is_error,
    exception
FROM system.query_log
WHERE query_start_time >= ?
  AND query_duration_ms >= ?
  AND type IN (2, 3, 4)
ORDER BY query_duration_ms DESC
LIMIT 1000`,
		since, slowMS,
	)
	if err != nil {
		return nil, fmt.Errorf("clickhouse query: %w", err)
	}
	defer rows.Close()

	var entries []QueryEntry
	for rows.Next() {
		var (
			queryTime           time.Time
			durationMS          uint64
			dbName, tableNames  string
			queryText, errorMsg string
			readRows, readBytes uint64
			memoryUsage         uint64
			isError             uint8
		)
		if err := rows.Scan(
			&queryTime, &durationMS,
			&dbName, &tableNames, &queryText,
			&readRows, &readBytes, &memoryUsage,
			&isError, &errorMsg,
		); err != nil {
			return nil, fmt.Errorf("clickhouse scan: %w", err)
		}
		if dbName != "" && !c.target.IsDBAllowed(dbName) {
			continue
		}
		entries = append(entries, QueryEntry{
			QueryTime:   queryTime,
			DurationMS:  int64(durationMS),
			DBName:      dbName,
			TableNames:  tableNames,
			QueryText:   strings.TrimSpace(queryText),
			ReadRows:    int64(readRows),
			ReadBytes:   int64(readBytes),
			MemoryBytes: int64(memoryUsage),
			IsError:     isError != 0,
			ErrorMsg:    errorMsg,
		})
	}
	return entries, rows.Err()
}
