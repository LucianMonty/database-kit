package optimize

import (
	"context"
	"fmt"
	"time"

	"database-kit/internal/monitor/config"

	ch "github.com/ClickHouse/clickhouse-go/v2"
)

// CHOptimizer runs OPTIMIZE TABLE FINAL on ClickHouse MergeTree tables.
type CHOptimizer struct {
	target *config.Target
	conn   ch.Conn
}

// NewCHOptimizer opens a ClickHouse connection and returns the optimizer with its cleanup func.
func NewCHOptimizer(_ context.Context, target *config.Target) (*CHOptimizer, func(), error) {
	opts, err := ch.ParseDSN(target.DSN)
	if err != nil {
		return nil, nil, fmt.Errorf("clickhouse parse dsn: %w", err)
	}
	conn, err := ch.Open(opts)
	if err != nil {
		return nil, nil, fmt.Errorf("clickhouse open: %w", err)
	}
	return &CHOptimizer{target: target, conn: conn}, func() { conn.Close() }, nil
}

// Tables lists all MergeTree-family tables, applying the config filter and dbFilter.
func (o *CHOptimizer) Tables(ctx context.Context, dbFilter []string) ([][2]string, error) {
	rows, err := o.conn.Query(ctx, `
SELECT database, name
FROM system.tables
WHERE engine LIKE '%MergeTree%'
ORDER BY database, name`)
	if err != nil {
		return nil, fmt.Errorf("list tables: %w", err)
	}
	defer rows.Close()

	dbSet := toSet(dbFilter)
	var tables [][2]string
	for rows.Next() {
		var dbName, tableName string
		if err := rows.Scan(&dbName, &tableName); err != nil {
			return nil, err
		}
		if !o.target.IsDBAllowed(dbName) {
			continue
		}
		if len(dbSet) > 0 && !dbSet[dbName] {
			continue
		}
		tables = append(tables, [2]string{dbName, tableName})
	}
	return tables, rows.Err()
}

// Optimize runs OPTIMIZE TABLE `db`.`table` FINAL.
func (o *CHOptimizer) Optimize(ctx context.Context, db, table string) (time.Duration, error) {
	start := time.Now()
	err := o.conn.Exec(ctx, fmt.Sprintf("OPTIMIZE TABLE `%s`.`%s` FINAL", db, table))
	return time.Since(start), err
}
