package collector

import (
	"context"
	"fmt"

	"database-kit/internal/monitor/config"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	mgopts "go.mongodb.org/mongo-driver/v2/mongo/options"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

// MongoCollector 从 MongoDB 并发采集各 collection 的 collStats 指标。
type MongoCollector struct {
	target *config.Target
}

// NewMongoCollector 创建 MongoDB 采集器。
func NewMongoCollector(target *config.Target) *MongoCollector {
	return &MongoCollector{target: target}
}

// collStatsResult 保存单次 collStats 的结果。
type collStatsResult struct {
	dbName     string
	collName   string
	rowCount   int64
	diskBytes  int64
	rawBytes   int64
	indexBytes int64
	freeBytes  *int64
}

// Collect 列举所有数据库和 collection，并发采集 collStats。
func (c *MongoCollector) Collect(ctx context.Context) ([]TableMetric, error) {
	client, err := mongo.Connect(mgopts.Client().ApplyURI(c.target.DSN))
	if err != nil {
		return nil, fmt.Errorf("mongodb connect: %w", err)
	}
	defer client.Disconnect(context.Background())

	dbNames, err := client.ListDatabaseNames(ctx, bson.D{})
	if err != nil {
		return nil, fmt.Errorf("mongodb list databases: %w", err)
	}

	// 收集所有 (db, collection) 对
	type dbColl struct{ db, coll string }
	var targets []dbColl
	for _, dbName := range dbNames {
		if !c.target.IsDBAllowed(dbName) {
			continue
		}
		db := client.Database(dbName)
		colls, err := db.ListCollectionNames(ctx, bson.D{})
		if err != nil {
			return nil, fmt.Errorf("mongodb list collections in %q: %w", dbName, err)
		}
		for _, coll := range colls {
			targets = append(targets, dbColl{dbName, coll})
		}
	}

	// 并发采集 collStats
	concurrency := int64(c.target.CollectConcurrency)
	if concurrency <= 0 {
		concurrency = 4
	}
	sem := semaphore.NewWeighted(concurrency)

	results := make([]collStatsResult, len(targets))
	g, gctx := errgroup.WithContext(ctx)

	for i, t := range targets {
		i, t := i, t
		if err := sem.Acquire(gctx, 1); err != nil {
			return nil, err
		}
		g.Go(func() error {
			defer sem.Release(1)
			res, err := fetchCollStats(gctx, client, t.db, t.coll)
			if err != nil {
				return err
			}
			results[i] = *res
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, fmt.Errorf("mongodb collect stats: %w", err)
	}

	metrics := make([]TableMetric, 0, len(results))
	for _, r := range results {
		idxBytes := r.indexBytes
		m := TableMetric{
			DBName:     r.dbName,
			TableName:  r.collName,
			RowCount:   r.rowCount,
			DiskBytes:  r.diskBytes,
			RawBytes:   r.rawBytes,
			IndexBytes: &idxBytes,
			FreeBytes:  r.freeBytes,
		}
		metrics = append(metrics, m)
	}
	return metrics, nil
}

func fetchCollStats(ctx context.Context, client *mongo.Client, dbName, collName string) (*collStatsResult, error) {
	db := client.Database(dbName)
	cmd := bson.D{{Key: "collStats", Value: collName}}
	var raw bson.M
	if err := db.RunCommand(ctx, cmd).Decode(&raw); err != nil {
		return nil, fmt.Errorf("collStats %s.%s: %w", dbName, collName, err)
	}

	res := &collStatsResult{
		dbName:   dbName,
		collName: collName,
	}
	res.rowCount = toInt64(raw["count"])
	res.diskBytes = toInt64(raw["storageSize"])
	res.rawBytes = toInt64(raw["size"])
	res.indexBytes = toInt64(raw["totalIndexSize"])

	// freeStorageSize 仅 MongoDB 4.4+ 存在
	if v, ok := raw["freeStorageSize"]; ok {
		fb := toInt64(v)
		res.freeBytes = &fb
	}

	return res, nil
}

func toInt64(v interface{}) int64 {
	switch x := v.(type) {
	case int32:
		return int64(x)
	case int64:
		return x
	case float64:
		return int64(x)
	}
	return 0
}
