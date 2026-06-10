package optimize

import (
	"context"
	"fmt"
	"strings"
	"time"

	"database-kit/internal/monitor/config"

	"github.com/jackc/pgx/v5"
)

// PGOptimizer 对 PostgreSQL 表执行 VACUUM ANALYZE。
type PGOptimizer struct {
	target *config.Target
	conn   *pgx.Conn
}

// NewPGOptimizer 建立 PostgreSQL 连接并返回优化器及其清理函数。
func NewPGOptimizer(ctx context.Context, target *config.Target) (*PGOptimizer, func(), error) {
	conn, err := pgx.Connect(ctx, target.DSN)
	if err != nil {
		return nil, nil, fmt.Errorf("postgres connect: %w", err)
	}
	return &PGOptimizer{target: target, conn: conn},
		func() { conn.Close(context.Background()) },
		nil
}

// Tables 列举所有用户表（schema 作为 db 维度），应用配置过滤和 dbFilter。
func (o *PGOptimizer) Tables(ctx context.Context, dbFilter []string) ([][2]string, error) {
	rows, err := o.conn.Query(ctx, `
SELECT table_schema, table_name
FROM information_schema.tables
WHERE table_type = 'BASE TABLE'
  AND table_schema NOT IN ('information_schema', 'pg_catalog', 'pg_toast')
  AND table_schema NOT LIKE 'pg_temp%'
  AND table_schema NOT LIKE 'pg_toast_temp%'
ORDER BY table_schema, table_name`)
	if err != nil {
		return nil, fmt.Errorf("list tables: %w", err)
	}
	defer rows.Close()

	dbSet := toSet(dbFilter)
	var tables [][2]string
	for rows.Next() {
		var schema, tableName string
		if err := rows.Scan(&schema, &tableName); err != nil {
			return nil, err
		}
		if !o.target.IsDBAllowed(schema) {
			continue
		}
		if len(dbSet) > 0 && !dbSet[schema] {
			continue
		}
		tables = append(tables, [2]string{schema, tableName})
	}
	return tables, rows.Err()
}

// Optimize 对单张表执行 VACUUM ANALYZE。
func (o *PGOptimizer) Optimize(ctx context.Context, schema, table string) (time.Duration, error) {
	start := time.Now()
	// VACUUM 不能在事务块内执行，pgx 单连接默认 autocommit，可直接执行
	_, err := o.conn.Exec(ctx, fmt.Sprintf(
		`VACUUM ANALYZE %s.%s`,
		pgOptQuoteIdent(schema), pgOptQuoteIdent(table),
	))
	return time.Since(start), err
}

func pgOptQuoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}
