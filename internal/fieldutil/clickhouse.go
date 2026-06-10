package fieldutil

import (
	"context"
	"fmt"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"

	"database-kit/internal/monitor/config"
)

// 自动探测时间列的优先级列表（名称精确匹配，不区分大小写）。
var timeColCandidates = []string{
	"event_time", "created_at", "timestamp", "_time", "time",
	"date", "updated_at", "created", "ts", "log_time",
}

// CHAnalyzer 对 ClickHouse 各表的字段做利用率分析。
type CHAnalyzer struct {
	target *config.Target
}

// NewCHAnalyzer 创建 ClickHouse 分析器。
func NewCHAnalyzer(target *config.Target) *CHAnalyzer {
	return &CHAnalyzer{target: target}
}

// columnInfo 存储从 system.columns 读取的列元数据。
type columnInfo struct {
	Name string
	Type string
}

func (a *CHAnalyzer) Analyze(ctx context.Context, since time.Time, _ int) ([]FieldStat, error) {
	opts, err := ch.ParseDSN(a.target.DSN)
	if err != nil {
		return nil, fmt.Errorf("clickhouse parse dsn: %w", err)
	}
	conn, err := ch.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("clickhouse open: %w", err)
	}
	defer conn.Close()

	// 获取所有用户表
	tables, err := a.listTables(ctx, conn)
	if err != nil {
		return nil, err
	}

	var stats []FieldStat
	for _, tb := range tables {
		cols, err := a.getColumns(ctx, conn, tb[0], tb[1])
		if err != nil {
			fmt.Printf("[field-util][WARN] CH get columns %s.%s: %v\n", tb[0], tb[1], err)
			continue
		}
		if len(cols) == 0 {
			continue
		}
		timeCol := detectTimeCol(cols)
		tableStats, err := a.analyzeTable(ctx, conn, tb[0], tb[1], timeCol, since, cols)
		if err != nil {
			fmt.Printf("[field-util][WARN] CH analyze %s.%s: %v\n", tb[0], tb[1], err)
			continue
		}
		stats = append(stats, tableStats...)
	}
	return stats, nil
}

func (a *CHAnalyzer) listTables(ctx context.Context, conn ch.Conn) ([][2]string, error) {
	rows, err := conn.Query(ctx, `
SELECT database, name
FROM system.tables
WHERE database NOT IN ('system', 'information_schema', 'INFORMATION_SCHEMA')
  AND engine NOT IN ('View', 'MaterializedView', 'Dictionary', 'Null')
ORDER BY database, name`)
	if err != nil {
		return nil, fmt.Errorf("list tables: %w", err)
	}
	defer rows.Close()

	var tables [][2]string
	for rows.Next() {
		var db, name string
		if err := rows.Scan(&db, &name); err != nil {
			return nil, err
		}
		if !a.target.IsDBAllowed(db) {
			continue
		}
		tables = append(tables, [2]string{db, name})
	}
	return tables, rows.Err()
}

func (a *CHAnalyzer) getColumns(ctx context.Context, conn ch.Conn, db, table string) ([]columnInfo, error) {
	rows, err := conn.Query(ctx, `
SELECT name, type
FROM system.columns
WHERE database = ? AND table = ?
ORDER BY position`,
		db, table,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var cols []columnInfo
	for rows.Next() {
		var c columnInfo
		if err := rows.Scan(&c.Name, &c.Type); err != nil {
			return nil, err
		}
		cols = append(cols, c)
	}
	return cols, rows.Err()
}

// analyzeTable 构建并执行单张表的字段利用率聚合查询。
func (a *CHAnalyzer) analyzeTable(ctx context.Context, conn ch.Conn, db, table, timeCol string, since time.Time, cols []columnInfo) ([]FieldStat, error) {
	// 构建 SELECT 表达式：每个 Nullable 列计 null，每个 String 列计 empty。
	// 用直接索引（nullIdx / emptyIdx）追踪每列对应的 countIf 位置，
	// 避免事后重新解析 SQL 字符串。
	var selects []string
	selects = append(selects, "count()")

	type colCheck struct {
		col      columnInfo
		nullIdx  int // counts[] 中 null 计数的下标，-1 表示不适用
		emptyIdx int // counts[] 中 empty 计数的下标，-1 表示不适用
	}
	var checks []colCheck
	nCounters := 0

	for _, col := range cols {
		cc := colCheck{col: col, nullIdx: -1, emptyIdx: -1}
		safe := chQuoteIdent(col.Name)

		if isNullable(col.Type) {
			selects = append(selects, fmt.Sprintf("countIf(isNull(%s))", safe))
			cc.nullIdx = nCounters
			nCounters++
		}
		if isStringType(col.Type) {
			if isNullable(col.Type) {
				// Nullable String：排除 NULL 后再判空，避免双重计数
				selects = append(selects, fmt.Sprintf(
					"countIf(NOT isNull(%s) AND empty(assumeNotNull(%s)))",
					safe, safe,
				))
			} else {
				selects = append(selects, fmt.Sprintf("countIf(empty(%s))", safe))
			}
			cc.emptyIdx = nCounters
			nCounters++
		}
		if cc.nullIdx != -1 || cc.emptyIdx != -1 {
			checks = append(checks, cc)
		}
	}

	if len(checks) == 0 {
		return nil, nil
	}

	// WHERE 子句：有时间列则过滤最近数据
	where := ""
	if timeCol != "" {
		where = fmt.Sprintf("WHERE %s >= toDateTime('%s')", chQuoteIdent(timeCol), since.UTC().Format("2006-01-02 15:04:05"))
	}

	query := fmt.Sprintf("SELECT %s FROM %s.%s %s",
		strings.Join(selects, ", "), chQuoteIdent(db), chQuoteIdent(table), where)

	rows, err := conn.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("analyze query: %w", err)
	}
	defer rows.Close()

	if !rows.Next() {
		return nil, rows.Err()
	}

	// 动态扫描：1 个 total + nCounters 个计数列
	ptrs := make([]interface{}, 1+nCounters)
	var total uint64
	ptrs[0] = &total
	counts := make([]uint64, nCounters)
	for i := range counts {
		ptrs[i+1] = &counts[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return nil, fmt.Errorf("scan analyze result: %w", err)
	}

	var stats []FieldStat
	for _, cc := range checks {
		st := FieldStat{
			DBName:     db,
			TableName:  table,
			FieldName:  cc.col.Name,
			FieldType:  cc.col.Type,
			TotalCount: int64(total),
		}
		if cc.nullIdx >= 0 {
			st.NullCount = int64(counts[cc.nullIdx])
		}
		if cc.emptyIdx >= 0 {
			st.EmptyCount = int64(counts[cc.emptyIdx])
		}
		st.UtilRate = utilRate(st.TotalCount, st.NullCount+st.EmptyCount)
		stats = append(stats, st)
	}
	return stats, nil
}

// detectTimeCol 在列列表中按优先级查找时间列。
func detectTimeCol(cols []columnInfo) string {
	nameMap := make(map[string]columnInfo, len(cols))
	for _, c := range cols {
		nameMap[strings.ToLower(c.Name)] = c
	}
	for _, candidate := range timeColCandidates {
		if col, ok := nameMap[candidate]; ok {
			t := strings.ToLower(col.Type)
			if strings.Contains(t, "datetime") || strings.Contains(t, "date") {
				return col.Name
			}
		}
	}
	return ""
}

func isNullable(colType string) bool {
	return strings.HasPrefix(colType, "Nullable(") ||
		strings.Contains(colType, "LowCardinality(Nullable(")
}

func isStringType(colType string) bool {
	t := colType
	// 迭代剥离 LowCardinality( 和 Nullable( 包装，支持任意嵌套顺序：
	// Nullable(String)、LowCardinality(String)、LowCardinality(Nullable(String))、
	// Nullable(LowCardinality(String)) 等均可正确识别。
	for {
		prev := t
		if after, ok := strings.CutPrefix(t, "LowCardinality("); ok {
			t = strings.TrimSuffix(after, ")")
		}
		if after, ok := strings.CutPrefix(t, "Nullable("); ok {
			t = strings.TrimSuffix(after, ")")
		}
		if t == prev {
			break
		}
	}
	return strings.HasPrefix(t, "String") || strings.HasPrefix(t, "FixedString")
}

// chQuoteIdent 用反引号包裹 ClickHouse 标识符，内部反引号以双写形式转义。
func chQuoteIdent(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func utilRate(total, invalid int64) float64 {
	if total == 0 {
		return 1.0
	}
	valid := total - invalid
	if valid < 0 {
		valid = 0
	}
	return float64(valid) / float64(total)
}
