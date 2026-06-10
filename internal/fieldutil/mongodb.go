package fieldutil

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	mgopts "go.mongodb.org/mongo-driver/v2/mongo/options"

	"database-kit/internal/monitor/config"
)

const defaultSample = 10000

// MongoAnalyzer 对 MongoDB 各 collection 的字段做利用率分析。
//
// 分析策略：服务端聚合（$objectToArray + $facet），不拉取完整文档。
// 按 _id 降序取最近 sample 条，利用 ObjectId 隐含的插入时间实现"最近数据"语义。
type MongoAnalyzer struct {
	target *config.Target
}

// NewMongoAnalyzer 创建 MongoDB 分析器。
func NewMongoAnalyzer(target *config.Target) *MongoAnalyzer {
	return &MongoAnalyzer{target: target}
}

func (a *MongoAnalyzer) Analyze(ctx context.Context, _ time.Time, sample int) ([]FieldStat, error) {
	if sample <= 0 {
		sample = defaultSample
	}

	client, err := mongo.Connect(mgopts.Client().ApplyURI(a.target.DSN))
	if err != nil {
		return nil, fmt.Errorf("mongodb connect: %w", err)
	}
	defer client.Disconnect(context.Background())

	dbNames, err := client.ListDatabaseNames(ctx, bson.D{})
	if err != nil {
		return nil, fmt.Errorf("list databases: %w", err)
	}

	// 枚举所有需要分析的 (db, collection)
	type collTarget struct {
		dbName string
		coll   *mongo.Collection
	}
	var targets []collTarget
	for _, dbName := range dbNames {
		if !a.target.IsDBAllowed(dbName) {
			continue
		}
		db := client.Database(dbName)
		names, err := db.ListCollectionNames(ctx, bson.D{})
		if err != nil {
			fmt.Printf("[field-util][WARN] list collections %q: %v\n", dbName, err)
			continue
		}
		for _, name := range names {
			targets = append(targets, collTarget{dbName: dbName, coll: db.Collection(name)})
		}
	}

	concurrency := a.target.CollectConcurrency
	if concurrency <= 0 {
		concurrency = 4
	}
	sem := make(chan struct{}, concurrency)

	var mu sync.Mutex
	var stats []FieldStat
	var wg sync.WaitGroup

loop:
	for _, t := range targets {
		t := t
		select {
		case <-ctx.Done():
			break loop
		case sem <- struct{}{}:
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			cs, err := analyzeMongoCollection(ctx, t.dbName, t.coll, sample)
			if err != nil {
				fmt.Printf("[field-util][WARN] mongo analyze %s.%s: %v\n", t.dbName, t.coll.Name(), err)
				return
			}
			mu.Lock()
			stats = append(stats, cs...)
			mu.Unlock()
		}()
	}
	wg.Wait()

	return stats, nil
}

// facetResult 对应 $facet 聚合的输出结构。
type facetResult struct {
	Count []struct {
		Total int64 `bson:"total"`
	} `bson:"count"`
	Fields []struct {
		Name    string `bson:"_id"`
		Present int64  `bson:"present"`
		Nulls   int64  `bson:"nulls"`
		Empties int64  `bson:"empties"`
	} `bson:"fields"`
}

// analyzeMongoCollection 通过服务端聚合统计各字段的 null/missing/empty 数量，
// 不向客户端传输完整文档，仅传输聚合结果。
func analyzeMongoCollection(ctx context.Context, dbName string, coll *mongo.Collection, sample int) ([]FieldStat, error) {
	// pipeline：
	//   1. 按 _id 降序取最近 sample 条（走 _id 索引，无全表扫）
	//   2. $facet 同时统计：
	//      - count: 实际命中的文档总数
	//      - fields: 将文档展开为 k/v 对，服务端统计每个字段的出现次数、null 数、空字符串数
	pipeline := bson.A{
		bson.D{{Key: "$sort", Value: bson.D{{Key: "_id", Value: -1}}}},
		bson.D{{Key: "$limit", Value: int64(sample)}},
		bson.D{{Key: "$facet", Value: bson.D{
			{Key: "count", Value: bson.A{
				bson.D{{Key: "$count", Value: "total"}},
			}},
			{Key: "fields", Value: bson.A{
				// 将文档顶层字段展开为数组 [{k, v}, ...]
				bson.D{{Key: "$project", Value: bson.D{
					{Key: "_id", Value: 0},
					{Key: "f", Value: bson.D{{Key: "$objectToArray", Value: "$$ROOT"}}},
				}}},
				bson.D{{Key: "$unwind", Value: "$f"}},
				// 跳过 _id 字段
				bson.D{{Key: "$match", Value: bson.D{
					{Key: "f.k", Value: bson.D{{Key: "$ne", Value: "_id"}}},
				}}},
				// 按字段名聚合：出现次数、null 数、空字符串数
				bson.D{{Key: "$group", Value: bson.D{
					{Key: "_id", Value: "$f.k"},
					{Key: "present", Value: bson.D{{Key: "$sum", Value: 1}}},
					{Key: "nulls", Value: bson.D{{Key: "$sum", Value: bson.D{
						{Key: "$cond", Value: bson.A{
							bson.D{{Key: "$eq", Value: bson.A{"$f.v", nil}}},
							1, 0,
						}},
					}}}},
					{Key: "empties", Value: bson.D{{Key: "$sum", Value: bson.D{
						{Key: "$cond", Value: bson.A{
							bson.D{{Key: "$eq", Value: bson.A{"$f.v", ""}}},
							1, 0,
						}},
					}}}},
				}}},
			}},
		}}},
	}

	cur, err := coll.Aggregate(ctx, pipeline)
	if err != nil {
		return nil, fmt.Errorf("aggregate: %w", err)
	}
	defer cur.Close(ctx)

	var results []facetResult
	if err := cur.All(ctx, &results); err != nil {
		return nil, fmt.Errorf("decode result: %w", err)
	}
	if len(results) == 0 || len(results[0].Count) == 0 {
		return nil, nil
	}

	total := results[0].Count[0].Total
	if total == 0 {
		return nil, nil
	}

	fields := results[0].Fields
	stats := make([]FieldStat, 0, len(fields))
	for _, f := range fields {
		// missing = 文档存在但该字段不存在（$objectToArray 展开时不会产生该 k/v）
		missing := total - f.Present
		nullCount := f.Nulls + missing
		invalid := nullCount + f.Empties
		stats = append(stats, FieldStat{
			DBName:     dbName,
			TableName:  coll.Name(),
			FieldName:  f.Name,
			FieldType:  "mixed",
			TotalCount: total,
			NullCount:  nullCount,
			EmptyCount: f.Empties,
			UtilRate:   utilRate(total, invalid),
		})
	}
	return stats, nil
}
