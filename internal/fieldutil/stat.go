package fieldutil

import (
	"context"
	"time"
)

// FieldStat 保存单个字段的利用率统计。
type FieldStat struct {
	DBName     string
	TableName  string
	FieldName  string
	FieldType  string
	TotalCount int64
	NullCount  int64   // NULL 值数量（仅 Nullable 列）
	EmptyCount int64   // 空字符串数量（仅 String 类型列）
	UtilRate   float64 // (total - null - empty) / total；total=0 时为 1.0
}

// Analyzer 对最近一段时间的数据做字段利用率分析。
type Analyzer interface {
	// Analyze 返回所有表的字段利用率统计。
	// since 指定时间下界；sample 为 MongoDB 采样文档数（ClickHouse 忽略此参数）。
	Analyze(ctx context.Context, since time.Time, sample int) ([]FieldStat, error)
}
