package collector

import "context"

// Collector 是统一的数据库指标采集接口。
type Collector interface {
	Collect(ctx context.Context) ([]TableMetric, error)
}

// TableMetric 表示一张表在某个时刻的用量指标。
// IndexBytes 和 FreeBytes 为 nil 表示该数据源不支持此指标。
type TableMetric struct {
	DBName     string
	TableName  string
	RowCount   int64
	DiskBytes  int64  // CH: bytes_on_disk / Mongo: storageSize
	RawBytes   int64  // CH: data_uncompressed_bytes / Mongo: size
	IndexBytes *int64 // 仅 MongoDB: totalIndexSize
	FreeBytes  *int64 // 仅 MongoDB 4.4+: freeStorageSize
}
