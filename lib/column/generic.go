package column

import (
	"database/sql"
	"database/sql/driver"
	"fmt"
	"reflect"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column/hooks"
)

type typedColumn[V, C any] struct {
	col   proto.ColumnOf[C]
	hooks []hooks.Hook[C]

	rowFn func(col proto.ColumnOf[C], row int) V
}

func (tc *typedColumn[V, C]) scanType() reflect.Type {
	return reflect.TypeFor[V]()
}

func (tc *typedColumn[V, C]) rows() int {
	return tc.col.Rows()
}

func (tc *typedColumn[V, C]) reset() {
	tc.col.Reset()
}

func (tc *typedColumn[V, C]) row(i int, ptr bool) any {
	var dest V
	if err := tc.scanRow("", &dest, i); err != nil {
		// this should be unreachable
		// every column must scan into the base type V
		return nil
	}

	if ptr {
		return &dest
	}
	return dest

	// value := tc.rowFn(tc.col, i)
	// if ptr {
	// 	return &value
	// }
	// return value
}

func (tc *typedColumn[V, C]) scanRow(t Type, dest any, row int) error {
	for _, h := range tc.hooks {
		if h.ScanHook != nil {
			if ok, err := h.ScanHook(tc.col, dest, row); ok {
				return err
			}
		}
	}

	// This block can be implemented in a separate hook, which would eliminate the rowFn field.
	// But it is used almost everywhere, so maybe it's better to keep it here.
	if scanner, ok := dest.(sql.Scanner); ok {
		return scanner.Scan(tc.rowFn(tc.col, row))
	}

	return &ColumnConverterError{
		Op:   "ScanRow",
		To:   fmt.Sprintf("%T", dest),
		From: string(t),
		Hint: fmt.Sprintf("try using *%s", tc.scanType()),
	}
}

func (tc *typedColumn[V, C]) append(t Type, values any) ([]uint8, error) {
	for _, h := range tc.hooks {
		if h.AppendHook != nil {
			if ok, nulls, err := h.AppendHook(tc.col, values); ok {
				return nulls, err
			}
		}
	}

	if valuer, ok := values.(driver.Valuer); ok {
		v, err := valuer.Value()
		if err != nil {
			return nil, &ColumnConverterError{
				Op:   "Append",
				To:   string(t),
				From: fmt.Sprintf("%T", values),
				Hint: "could not get driver.Valuer value",
			}
		}
		return tc.append(t, v)
	}

	return nil, &ColumnConverterError{
		Op:   "Append",
		To:   string(t),
		From: fmt.Sprintf("%T", values),
	}
}

func (tc *typedColumn[V, C]) appendRow(t Type, value any) error {
	for _, h := range tc.hooks {
		if h.AppendRowHook != nil {
			if ok, err := h.AppendRowHook(tc.col, value); ok {
				return err
			}
		}
	}

	if valuer, ok := value.(driver.Valuer); ok {
		v, err := valuer.Value()
		if err != nil {
			return &ColumnConverterError{
				Op:   "AppendRow",
				To:   string(t),
				From: fmt.Sprintf("%T", value),
				Hint: "could not get driver.Valuer value",
			}
		}
		return tc.appendRow(t, v)
	}

	return &ColumnConverterError{
		Op:   "AppendRow",
		To:   string(t),
		From: fmt.Sprintf("%T", value),
	}
}

func (tc *typedColumn[V, C]) decode(reader *proto.Reader, rows int) error {
	return tc.col.DecodeColumn(reader, rows)
}

func (tc *typedColumn[V, C]) encode(buffer *proto.Buffer) {
	tc.col.EncodeColumn(buffer)
}
