package querylog

import (
	"context"
	"time"
)

// QueryEntry 表示一条查询执行记录。
type QueryEntry struct {
	QueryTime   time.Time
	DurationMS  int64
	DBName      string
	TableNames  string // 逗号分隔
	QueryText   string
	ReadRows    int64
	ReadBytes   int64
	MemoryBytes int64
	IsError     bool
	ErrorMsg    string
}

// Collector 采集最近的查询日志。
type Collector interface {
	// Collect 返回 since 之后、执行时长 >= slowMS 毫秒的查询记录。
	// slowMS=0 采集所有查询。
	Collect(ctx context.Context, since time.Time, slowMS int64) ([]QueryEntry, error)
}
