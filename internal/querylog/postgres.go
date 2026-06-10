package querylog

import (
	"context"
	"fmt"
	"strings"
	"time"

	"database-kit/internal/monitor/config"

	"github.com/jackc/pgx/v5"
)

// PGCollector 从 PostgreSQL pg_stat_statements 采集慢查询记录。
// 要求目标库已安装 pg_stat_statements 扩展。
// 注意：pg_stat_statements 存储的是累计聚合统计，since 参数不适用于 PostgreSQL，
// 每次采集返回当前 mean_exec_time >= slowMS 的所有归一化查询（用最新快照替换旧数据）。
type PGCollector struct {
	target *config.Target
}

// NewPGCollector 创建 PostgreSQL 查询日志采集器。
func NewPGCollector(target *config.Target) *PGCollector {
	return &PGCollector{target: target}
}

func (c *PGCollector) Collect(ctx context.Context, _ time.Time, slowMS int64) ([]QueryEntry, error) {
	conn, err := pgx.Connect(ctx, c.target.DSN)
	if err != nil {
		return nil, fmt.Errorf("postgres connect: %w", err)
	}
	defer conn.Close(ctx)

	rows, err := conn.Query(ctx, `
SELECT
    mean_exec_time::bigint                                                 AS duration_ms,
    LEFT(query, 2000)                                                      AS query_text,
    CASE WHEN calls > 0 THEN (rows / calls)::bigint ELSE 0 END            AS read_rows,
    CASE WHEN calls > 0 THEN
        ((shared_blks_hit + shared_blks_read) * 8192 / calls)::bigint
    ELSE 0 END                                                             AS read_bytes
FROM pg_stat_statements
WHERE calls > 0
  AND mean_exec_time >= $1
ORDER BY mean_exec_time DESC
LIMIT 1000`,
		float64(slowMS),
	)
	if err != nil {
		if strings.Contains(err.Error(), "pg_stat_statements") || strings.Contains(err.Error(), "42P01") {
			return nil, fmt.Errorf("pg_stat_statements is not available; run: CREATE EXTENSION pg_stat_statements")
		}
		return nil, fmt.Errorf("postgres query pg_stat_statements: %w", err)
	}
	defer rows.Close()

	collectedAt := time.Now().UTC()
	var entries []QueryEntry
	for rows.Next() {
		var (
			durationMS          int64
			queryText           string
			readRows, readBytes int64
		)
		if err := rows.Scan(&durationMS, &queryText, &readRows, &readBytes); err != nil {
			return nil, fmt.Errorf("postgres scan: %w", err)
		}
		entries = append(entries, QueryEntry{
			QueryTime:  collectedAt,
			DurationMS: durationMS,
			QueryText:  strings.TrimSpace(queryText),
			ReadRows:   readRows,
			ReadBytes:  readBytes,
		})
	}
	return entries, rows.Err()
}
