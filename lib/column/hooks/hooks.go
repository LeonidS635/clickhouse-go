package hooks

import "github.com/ClickHouse/ch-go/proto"

type (
	scanHook[C any]      = func(col proto.ColumnOf[C], dest any, row int) (bool, error)
	appendHook[C any]    = func(col proto.ColumnOf[C], values any) (bool, []uint8, error)
	appendRowHook[C any] = func(col proto.ColumnOf[C], value any) (bool, error)
)

type Hook[C any] struct {
	ScanHook      scanHook[C]
	AppendHook    appendHook[C]
	AppendRowHook appendRowHook[C]
}
