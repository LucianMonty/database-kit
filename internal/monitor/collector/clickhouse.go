package collector

import (
	"context"
	"fmt"

	"database-kit/internal/monitor/config"

	ch "github.com/ClickHouse/clickhouse-go/v2"
)

// CHCollector 从 ClickHouse system.parts 采集表级指标。
type CHCollector struct {
	target *config.Target
}

// NewCHCollector 创建 ClickHouse 采集器。
func NewCHCollector(target *config.Target) *CHCollector {
	return &CHCollector{target: target}
}

// Collect 查询 system.parts 聚合各表的行数、磁盘占用、原始大小。
func (c *CHCollector) Collect(ctx context.Context) ([]TableMetric, error) {
	opts, err := ch.ParseDSN(c.target.DSN)
	if err != nil {
		return nil, fmt.Errorf("clickhouse parse dsn: %w", err)
	}
	conn, err := ch.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("clickhouse open: %w", err)
	}
	defer conn.Close()

	query := `
SELECT
    database,
    table,
    sum(rows)                    AS row_count,
    sum(bytes_on_disk)           AS disk_bytes,
    sum(data_uncompressed_bytes) AS raw_bytes
FROM system.parts
WHERE active = 1
GROUP BY database, table
ORDER BY database, table`

	rows, err := conn.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("clickhouse query: %w", err)
	}
	defer rows.Close()

	var metrics []TableMetric
	for rows.Next() {
		var dbName, tableName string
		var rowCount, diskBytes, rawBytes uint64
		if err := rows.Scan(&dbName, &tableName, &rowCount, &diskBytes, &rawBytes); err != nil {
			return nil, fmt.Errorf("clickhouse scan: %w", err)
		}
		if !c.target.IsDBAllowed(dbName) {
			continue
		}
		metrics = append(metrics, TableMetric{
			DBName:    dbName,
			TableName: tableName,
			RowCount:  int64(rowCount),
			DiskBytes: int64(diskBytes),
			RawBytes:  int64(rawBytes),
			// IndexBytes and FreeBytes are nil for ClickHouse
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse rows: %w", err)
	}
	return metrics, nil
}
