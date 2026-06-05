package mongodb

import (
	"context"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Driver 封装 MongoDB 客户端连接。
type Driver struct {
	uri    string
	client *mongo.Client
}

// New 创建一个新的 MongoDB Driver，uri 为 mongodb://[user:pass@]host:port/db 格式。
func New(uri string) *Driver {
	return &Driver{uri: uri}
}

// Connect 解析 URI 并建立到 MongoDB 的连接。
func (d *Driver) Connect(ctx context.Context) error {
	client, err := mongo.Connect(options.Client().ApplyURI(d.uri))
	if err != nil {
		return err
	}
	d.client = client
	return nil
}

// Ping 向 MongoDB 发送 ping 命令验证连接可用性。
func (d *Driver) Ping(ctx context.Context) error {
	return d.client.Ping(ctx, nil)
}

// Close 断开与 MongoDB 的连接并释放资源。
func (d *Driver) Close() error {
	return d.client.Disconnect(context.Background())
}
