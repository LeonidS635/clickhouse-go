package column

import (
	"database/sql/driver"
	"fmt"
	"reflect"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column/hooks"
)

type TypedColumn[V, C any] struct {
	name   string
	chType Type

	col proto.ColumnOf[C]

	scanHooks      []hooks.ScanHook[C]
	appendHooks    []hooks.AppendHook[C]
	appendRowHooks []hooks.AppendRowHook[C]
}

func (tc *TypedColumn[V, C]) Name() string {
	return tc.name
}

func (tc *TypedColumn[V, C]) Type() Type {
	return tc.chType
}

func (tc *TypedColumn[V, C]) ScanType() reflect.Type {
	return reflect.TypeFor[V]()
}

func (tc *TypedColumn[V, C]) Rows() int {
	return tc.col.Rows()
}

func (tc *TypedColumn[V, C]) Reset() {
	tc.col.Reset()
}

func (tc *TypedColumn[V, C]) Row(i int, ptr bool) any {
	var dest V
	if err := tc.ScanRow(&dest, i); err != nil {
		// this should be unreachable
		// every column must scan into the base type V
		return nil
	}

	if ptr {
		return &dest
	}
	return dest
}

func (tc *TypedColumn[V, C]) ScanRow(dest any, row int) error {
	for _, h := range tc.scanHooks {
		if ok, err := h(tc.col, dest, row); ok {
			return err
		}
	}

	return &ColumnConverterError{
		Op:   "ScanRow",
		To:   fmt.Sprintf("%T", dest),
		From: string(tc.chType),
		Hint: fmt.Sprintf("try using *%s", tc.ScanType()),
	}
}

func (tc *TypedColumn[V, C]) Append(values any) ([]uint8, error) {
	for _, h := range tc.appendHooks {
		if ok, nulls, err := h(tc.col, values); ok {
			return nulls, err
		}
	}

	if valuer, ok := values.(driver.Valuer); ok {
		v, err := valuer.Value()
		if err != nil {
			return nil, &ColumnConverterError{
				Op:   "Append",
				To:   string(tc.chType),
				From: fmt.Sprintf("%T", values),
				Hint: "could not get driver.Valuer value",
			}
		}
		return tc.Append(v)
	}

	return nil, &ColumnConverterError{
		Op:   "Append",
		To:   string(tc.chType),
		From: fmt.Sprintf("%T", values),
	}
}

func (tc *TypedColumn[V, C]) AppendRow(value any) error {
	for _, h := range tc.appendRowHooks {
		if ok, err := h(tc.col, value); ok {
			return err
		}
	}

	if valuer, ok := value.(driver.Valuer); ok {
		v, err := valuer.Value()
		if err != nil {
			return &ColumnConverterError{
				Op:   "AppendRow",
				To:   string(tc.chType),
				From: fmt.Sprintf("%T", value),
				Hint: "could not get driver.Valuer value",
			}
		}
		return tc.AppendRow(v)
	}

	return &ColumnConverterError{
		Op:   "AppendRow",
		To:   string(tc.chType),
		From: fmt.Sprintf("%T", value),
	}
}

func (tc *TypedColumn[V, C]) Decode(reader *proto.Reader, rows int) error {
	return tc.col.DecodeColumn(reader, rows)
}

func (tc *TypedColumn[V, C]) Encode(buffer *proto.Buffer) {
	tc.col.EncodeColumn(buffer)
}
