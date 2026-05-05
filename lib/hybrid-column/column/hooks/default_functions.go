package hooks

import "github.com/ClickHouse/ch-go/proto"

func DefaultZeroFn[T any]() T {
	var zero T
	return zero
}

func DefaultRowFn[T any](col proto.ColumnOf[T], row int) T {
	return col.Row(row)
}

func DefaultTypedRowFn[T any](typeID uint8) func(col proto.ColumnOf[T], row int) (T, uint8) {
	return func(col proto.ColumnOf[T], row int) (T, uint8) {
		return col.Row(row), typeID
	}
}

func DefaultAppendFn[T any](col proto.ColumnOf[T], values ...T) error {
	col.AppendArr(values)
	return nil
}
