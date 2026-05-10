package hooks

import (
	"github.com/ClickHouse/ch-go/proto"
)

func DefaultRowFn[T any](col proto.ColumnOf[T], row int) T {
	return col.Row(row)
}

func DefaultAppendFn[T any](col proto.ColumnOf[T], values ...T) error {
	col.AppendArr(values)
	return nil
}

func DefaultAppendRowFn[T any](col proto.ColumnOf[T], value T) error {
	col.Append(value)
	return nil
}
