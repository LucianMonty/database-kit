package report

import "context"

// Sink 是报告输出的扩展接口。
type Sink interface {
	Emit(ctx context.Context, report Report) error
}
