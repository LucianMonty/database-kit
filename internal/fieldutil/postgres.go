package fieldutil

import (
	"context"
	"fmt"
	"strings"
	"time"

	"database-kit/internal/monitor/config"

	"github.com/jackc/pgx/v5"
)

// PGAnalyzer 对 PostgreSQL 各表的字段做利用率分析。
// DBName 映射到 schema 名称，TableName 映射到表名。
type PGAnalyzer struct {
	target *config.Target
}

// NewPGAnalyzer 创建 PostgreSQL 分析器。
func NewPGAnalyzer(target *config.Target) *PGAnalyzer {
	return &PGAnalyzer{target: target}
}

// pgColumnInfo 存储从 information_schema.columns 读取的列元数据。
type pgColumnInfo struct {
	Name     string
	DataType string
}

func (a *PGAnalyzer) Analyze(ctx context.Context, since time.Time, _ int) ([]FieldStat, error) {
	conn, err := pgx.Connect(ctx, a.target.DSN)
	if err != nil {
		return nil, fmt.Errorf("postgres connect: %w", err)
	}
	defer conn.Close(ctx)

	tables, err := a.listTables(ctx, conn)
	if err != nil {
		return nil, err
	}

	var stats []FieldStat
	for _, tb := range tables {
		cols, err := a.getColumns(ctx, conn, tb[0], tb[1])
		if err != nil {
			fmt.Printf("[field-util][WARN] PG get columns %s.%s: %v\n", tb[0], tb[1], err)
			continue
		}
		if len(cols) == 0 {
			continue
		}
		timeCol := detectPGTimeCol(cols)
		tableStats, err := a.analyzeTable(ctx, conn, tb[0], tb[1], timeCol, since, cols)
		if err != nil {
			fmt.Printf("[field-util][WARN] PG analyze %s.%s: %v\n", tb[0], tb[1], err)
			continue
		}
		stats = append(stats, tableStats...)
	}
	return stats, nil
}

func (a *PGAnalyzer) listTables(ctx context.Context, conn *pgx.Conn) ([][2]string, error) {
	rows, err := conn.Query(ctx, `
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

	var tables [][2]string
	for rows.Next() {
		var schema, name string
		if err := rows.Scan(&schema, &name); err != nil {
			return nil, err
		}
		if !a.target.IsDBAllowed(schema) {
			continue
		}
		tables = append(tables, [2]string{schema, name})
	}
	return tables, rows.Err()
}

func (a *PGAnalyzer) getColumns(ctx context.Context, conn *pgx.Conn, schema, table string) ([]pgColumnInfo, error) {
	rows, err := conn.Query(ctx, `
SELECT column_name, data_type
FROM information_schema.columns
WHERE table_schema = $1 AND table_name = $2
ORDER BY ordinal_position`,
		schema, table,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var cols []pgColumnInfo
	for rows.Next() {
		var c pgColumnInfo
		if err := rows.Scan(&c.Name, &c.DataType); err != nil {
			return nil, err
		}
		cols = append(cols, c)
	}
	return cols, rows.Err()
}

// analyzeTable 构建并执行单张表的字段 NULL 率聚合查询。
func (a *PGAnalyzer) analyzeTable(ctx context.Context, conn *pgx.Conn, schema, table, timeCol string, since time.Time, cols []pgColumnInfo) ([]FieldStat, error) {
	// 第一个表达式为 count(*)，其余每列一个 count(*) FILTER (WHERE col IS NULL)
	selects := make([]string, 0, 1+len(cols))
	selects = append(selects, "COUNT(*)")

	for _, col := range cols {
		selects = append(selects, fmt.Sprintf(
			`COUNT(*) FILTER (WHERE %s IS NULL)`,
			pgQuoteIdent(col.Name),
		))
	}

	var where string
	if timeCol != "" {
		where = fmt.Sprintf("WHERE %s >= %s",
			pgQuoteIdent(timeCol),
			pgQuoteLiteral(since.UTC().Format("2006-01-02 15:04:05")),
		)
	}

	query := fmt.Sprintf("SELECT %s FROM %s.%s %s",
		strings.Join(selects, ", "),
		pgQuoteIdent(schema),
		pgQuoteIdent(table),
		where,
	)

	rows, err := conn.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("analyze query: %w", err)
	}
	defer rows.Close()

	if !rows.Next() {
		return nil, rows.Err()
	}

	// 动态扫描：1 个 total + N 个 null 计数
	ptrs := make([]any, 1+len(cols))
	var total int64
	ptrs[0] = &total
	nullCounts := make([]int64, len(cols))
	for i := range nullCounts {
		ptrs[i+1] = &nullCounts[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return nil, fmt.Errorf("scan analyze result: %w", err)
	}

	stats := make([]FieldStat, 0, len(cols))
	for i, col := range cols {
		nullCount := nullCounts[i]
		if total == 0 && nullCount == 0 {
			continue
		}
		stats = append(stats, FieldStat{
			DBName:     schema,
			TableName:  table,
			FieldName:  col.Name,
			FieldType:  col.DataType,
			TotalCount: total,
			NullCount:  nullCount,
			UtilRate:   utilRate(total, nullCount),
		})
	}
	return stats, nil
}

// detectPGTimeCol 在列列表中查找时间戳列，用于过滤近期数据。
func detectPGTimeCol(cols []pgColumnInfo) string {
	nameMap := make(map[string]pgColumnInfo, len(cols))
	for _, c := range cols {
		nameMap[strings.ToLower(c.Name)] = c
	}
	for _, candidate := range timeColCandidates {
		if col, ok := nameMap[candidate]; ok {
			t := strings.ToLower(col.DataType)
			if strings.Contains(t, "timestamp") || strings.Contains(t, "date") {
				return col.Name
			}
		}
	}
	return ""
}

func pgQuoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func pgQuoteLiteral(s string) string {
	return `'` + strings.ReplaceAll(s, `'`, `''`) + `'`
}
