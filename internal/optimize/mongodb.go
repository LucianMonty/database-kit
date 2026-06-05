package optimize

import (
	"context"
	"fmt"
	"time"

	"database-kit/internal/monitor/config"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	mgopts "go.mongodb.org/mongo-driver/v2/mongo/options"
)

// MongoOptimizer runs the compact command on MongoDB collections.
type MongoOptimizer struct {
	target *config.Target
	client *mongo.Client
}

// NewMongoOptimizer opens a MongoDB connection and returns the optimizer with its cleanup func.
func NewMongoOptimizer(_ context.Context, target *config.Target) (*MongoOptimizer, func(), error) {
	client, err := mongo.Connect(mgopts.Client().ApplyURI(target.DSN))
	if err != nil {
		return nil, nil, fmt.Errorf("mongodb connect: %w", err)
	}
	return &MongoOptimizer{target: target, client: client},
		func() { client.Disconnect(context.Background()) },
		nil
}

// Tables lists all collections across allowed databases, applying dbFilter.
func (o *MongoOptimizer) Tables(ctx context.Context, dbFilter []string) ([][2]string, error) {
	dbNames, err := o.client.ListDatabaseNames(ctx, bson.D{})
	if err != nil {
		return nil, fmt.Errorf("list databases: %w", err)
	}

	dbSet := toSet(dbFilter)
	var tables [][2]string
	for _, dbName := range dbNames {
		if !o.target.IsDBAllowed(dbName) {
			continue
		}
		if len(dbSet) > 0 && !dbSet[dbName] {
			continue
		}
		colls, err := o.client.Database(dbName).ListCollectionNames(ctx, bson.D{})
		if err != nil {
			return nil, fmt.Errorf("list collections in %q: %w", dbName, err)
		}
		for _, coll := range colls {
			tables = append(tables, [2]string{dbName, coll})
		}
	}
	return tables, nil
}

// Optimize runs the compact command on a single collection.
func (o *MongoOptimizer) Optimize(ctx context.Context, db, table string) (time.Duration, error) {
	start := time.Now()
	err := o.client.Database(db).RunCommand(ctx, bson.D{{Key: "compact", Value: table}}).Err()
	return time.Since(start), err
}
