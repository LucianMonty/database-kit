package querylog

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	mgopts "go.mongodb.org/mongo-driver/v2/mongo/options"

	"database-kit/internal/monitor/config"
)

// MongoCollector 从 MongoDB system.profile 采集慢查询记录。
// 要求目标库已开启 profiling（level 1 或 2）。
type MongoCollector struct {
	target *config.Target
}

// NewMongoCollector 创建 MongoDB 查询日志采集器。
func NewMongoCollector(target *config.Target) *MongoCollector {
	return &MongoCollector{target: target}
}

func (c *MongoCollector) Collect(ctx context.Context, since time.Time, slowMS int64) ([]QueryEntry, error) {
	client, err := mongo.Connect(mgopts.Client().ApplyURI(c.target.DSN))
	if err != nil {
		return nil, fmt.Errorf("mongodb connect: %w", err)
	}
	defer client.Disconnect(context.Background())

	dbNames, err := client.ListDatabaseNames(ctx, bson.D{})
	if err != nil {
		return nil, fmt.Errorf("mongodb list databases: %w", err)
	}

	var entries []QueryEntry
	for _, dbName := range dbNames {
		if !c.target.IsDBAllowed(dbName) {
			continue
		}
		dbEntries, err := c.collectDB(ctx, client, dbName, since, slowMS)
		if err != nil {
			// system.profile 不存在或 profiling 未开启时跳过该库
			fmt.Printf("[query-log][WARN] mongodb db %q: %v\n", dbName, err)
			continue
		}
		entries = append(entries, dbEntries...)
	}
	return entries, nil
}

func (c *MongoCollector) collectDB(ctx context.Context, client *mongo.Client, dbName string, since time.Time, slowMS int64) ([]QueryEntry, error) {
	filter := bson.D{
		{Key: "ts", Value: bson.D{{Key: "$gte", Value: since}}},
		{Key: "millis", Value: bson.D{{Key: "$gte", Value: slowMS}}},
	}
	opts := mgopts.Find().
		SetSort(bson.D{{Key: "millis", Value: -1}}).
		SetLimit(500)

	cur, err := client.Database(dbName).Collection("system.profile").Find(ctx, filter, opts)
	if err != nil {
		return nil, fmt.Errorf("find system.profile: %w", err)
	}
	defer cur.Close(ctx)

	var docs []bson.M
	if err := cur.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("decode profile docs: %w", err)
	}

	entries := make([]QueryEntry, 0, len(docs))
	for _, doc := range docs {
		e := QueryEntry{DBName: dbName}
		if ts, ok := doc["ts"].(time.Time); ok {
			e.QueryTime = ts
		}
		e.DurationMS = toMillis(doc["millis"])
		if ns, ok := doc["ns"].(string); ok {
			e.TableNames = ns
		}
		if op, ok := doc["op"].(string); ok {
			e.QueryText = op
		}
		if cmd, ok := doc["command"].(bson.M); ok {
			if b, err := json.Marshal(cmd); err == nil {
				e.QueryText = string(b)
			}
		}
		if keysExamined, ok := doc["keysExamined"].(int32); ok {
			e.ReadRows = int64(keysExamined)
		}
		if errMsg, ok := doc["errMsg"].(string); ok && errMsg != "" {
			e.IsError = true
			e.ErrorMsg = errMsg
		}
		entries = append(entries, e)
	}
	return entries, nil
}

func toMillis(v interface{}) int64 {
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
