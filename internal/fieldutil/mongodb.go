package fieldutil

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	mgopts "go.mongodb.org/mongo-driver/v2/mongo/options"

	"database-kit/internal/monitor/config"
)

const defaultSample = 10000

// MongoAnalyzer 对 MongoDB 各 collection 的字段做利用率分析。
// 通过采样最近 sample 条文档（按 _id 降序，ObjectId 编码时间），
// 统计每个字段的 null/缺失/空字符串比例。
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

	var stats []FieldStat
	for _, dbName := range dbNames {
		if !a.target.IsDBAllowed(dbName) {
			continue
		}
		db := client.Database(dbName)
		colls, err := db.ListCollectionNames(ctx, bson.D{})
		if err != nil {
			fmt.Printf("[field-util][WARN] mongo list collections %q: %v\n", dbName, err)
			continue
		}
		for _, coll := range colls {
			collStats, err := a.analyzeCollection(ctx, db, dbName, coll, sample)
			if err != nil {
				fmt.Printf("[field-util][WARN] mongo analyze %s.%s: %v\n", dbName, coll, err)
				continue
			}
			stats = append(stats, collStats...)
		}
	}
	return stats, nil
}

func (a *MongoAnalyzer) analyzeCollection(ctx context.Context, db *mongo.Database, dbName, collName string, sample int) ([]FieldStat, error) {
	// 取最近 sample 条文档（ObjectId _id 按时间递增，降序即最新）
	opts := mgopts.Find().
		SetSort(bson.D{{Key: "_id", Value: -1}}).
		SetLimit(int64(sample))

	cur, err := db.Collection(collName).Find(ctx, bson.D{}, opts)
	if err != nil {
		return nil, fmt.Errorf("find: %w", err)
	}
	defer cur.Close(ctx)

	var docs []bson.M
	if err := cur.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("decode docs: %w", err)
	}
	if len(docs) == 0 {
		return nil, nil
	}

	// 统计每个字段的 null/缺失/空字符串数
	type fieldAcc struct {
		total   int64
		missing int64 // 文档中不存在该字段
		null    int64 // 字段存在但值为 null
		empty   int64 // 字段为空字符串
	}
	acc := make(map[string]*fieldAcc)

	total := int64(len(docs))
	for _, doc := range docs {
		for k, v := range doc {
			if k == "_id" {
				continue
			}
			if acc[k] == nil {
				acc[k] = &fieldAcc{}
			}
			fa := acc[k]
			fa.total++
			if v == nil {
				fa.null++
			} else if s, ok := v.(string); ok && s == "" {
				fa.empty++
			}
		}
	}

	// 对出现过的字段：未出现的文档计为 missing
	stats := make([]FieldStat, 0, len(acc))
	for fieldName, fa := range acc {
		missing := total - fa.total
		invalid := fa.null + fa.empty + missing
		stats = append(stats, FieldStat{
			DBName:     dbName,
			TableName:  collName,
			FieldName:  fieldName,
			FieldType:  "mixed",
			TotalCount: total,
			NullCount:  fa.null + missing,
			EmptyCount: fa.empty,
			UtilRate:   utilRate(total, invalid),
		})
	}
	return stats, nil
}
