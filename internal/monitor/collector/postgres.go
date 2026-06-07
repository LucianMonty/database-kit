package collector

import (
	"context"
	"fmt"

	"database-kit/internal/monitor/config"

	"github.com/jackc/pgx/v5"
)

// PGCollector 从 PostgreSQL pg_stat_user_tables 采集表级指标。
// DBName 映射到 schema 名称，TableName 映射到表名，与 ClickHouse/MongoDB 的命名空间语义保持一致。
type PGCollector struct {
	target *config.Target
}

// NewPGCollector 创建 PostgreSQL 采集器。
func NewPGCollector(target *config.Target) *PGCollector {
	return &PGCollector{target: target}
}

// Collect 查询 pg_stat_user_tables 聚合各表的行数、磁盘占用及索引大小。
// DiskBytes = pg_total_relation_size（含索引），RawBytes = pg_table_size（仅堆+TOAST）。
func (c *PGCollector) Collect(ctx context.Context) ([]TableMetric, error) {
	conn, err := pgx.Connect(ctx, c.target.DSN)
	if err != nil {
		return nil, fmt.Errorf("postgres connect: %w", err)
	}
	defer conn.Close(ctx)

	rows, err := conn.Query(ctx, `
SELECT
    schemaname,
    tablename,
    COALESCE(n_live_tup, 0)                                                              AS row_count,
    pg_total_relation_size(quote_ident(schemaname)||'.'||quote_ident(tablename))         AS disk_bytes,
    pg_table_size(quote_ident(schemaname)||'.'||quote_ident(tablename))                  AS raw_bytes,
    pg_indexes_size(quote_ident(schemaname)||'.'||quote_ident(tablename))                AS index_bytes
FROM pg_stat_user_tables
ORDER BY schemaname, tablename`)
	if err != nil {
		return nil, fmt.Errorf("postgres query: %w", err)
	}
	defer rows.Close()

	var metrics []TableMetric
	for rows.Next() {
		var schemaName, tableName string
		var rowCount, diskBytes, rawBytes, indexBytes int64
		if err := rows.Scan(&schemaName, &tableName, &rowCount, &diskBytes, &rawBytes, &indexBytes); err != nil {
			return nil, fmt.Errorf("postgres scan: %w", err)
		}
		if !c.target.IsDBAllowed(schemaName) {
			continue
		}
		metrics = append(metrics, TableMetric{
			DBName:     schemaName,
			TableName:  tableName,
			RowCount:   rowCount,
			DiskBytes:  diskBytes,
			RawBytes:   rawBytes,
			IndexBytes: &indexBytes,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres rows: %w", err)
	}
	return metrics, nil
}
