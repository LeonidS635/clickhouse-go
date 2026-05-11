package clickhouse

import (
	"fmt"
	"reflect"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

type TypedBatch[T any] struct {
	b       driver.Batch
	indices [][]int
}

func NewTypedBatch[T any](b driver.Batch) (*TypedBatch[T], error) {
	tb := &TypedBatch[T]{b: b}

	rt := reflect.TypeFor[T]()
	if k := rt.Kind(); k != reflect.Struct {
		return nil, &OpError{
			Op:  "NewTypedBatch",
			Err: fmt.Errorf("T must be a struct type, got %s", k),
		}
	}

	cols := b.Columns()
	columnNames := make([]string, len(cols))
	for i, col := range cols {
		columnNames[i] = col.Name()
	}

	indices, err := getColumnIndices(columnNames, rt)
	if err != nil {
		return nil, &OpError{
			Op:  "NewTypedBatch",
			Err: err,
		}
	}

	tb.indices = indices
	return tb, nil
}

func (tb *TypedBatch[T]) AppendRows(value []*T) error {
	for _, v := range value {
		if err := tb.AppendOneRow(v); err != nil {
			return err
		}
	}
	return nil
}

func (tb *TypedBatch[T]) AppendOneRow(value *T) error {
	if value == nil {
		return &OpError{
			Op:  "TypedBatch.Append",
			Err: fmt.Errorf("value must be a non-nil pointer, got nil"),
		}
	}

	rv := reflect.ValueOf(value).Elem()

	valuesToAppend := make([]any, len(tb.indices))
	for i, idx := range tb.indices {
		valuesToAppend[i] = rv.FieldByIndex(idx).Interface()
	}

	return tb.b.Append(valuesToAppend...)
}

func (tb *TypedBatch[T]) Abort() error {
	return tb.b.Abort()
}

func (tb *TypedBatch[T]) Flush() error {
	return tb.b.Flush()
}

func (tb *TypedBatch[T]) Send() error {
	return tb.b.Send()
}

func (tb *TypedBatch[T]) IsSent() bool {
	return tb.b.IsSent()
}

func (tb *TypedBatch[T]) Rows() int {
	return tb.b.Rows()
}

func (tb *TypedBatch[T]) Columns() []column.Interface {
	return tb.b.Columns()
}

func (tb *TypedBatch[T]) Close() error {
	return tb.b.Close()
}

func (tb *TypedBatch[T]) Batch() driver.Batch {
	return tb.b
}
