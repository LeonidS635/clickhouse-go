package column

import (
	"database/sql/driver"
	"fmt"
	"reflect"
	"time"
	"unsafe"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type TypedColumn[V, C any] struct {
	name   string
	chType Type

	col proto.ColumnOf[C]

	scanHooks      []hooks.ScanHook[C]
	appendHooks    []hooks.AppendHook[C]
	appendRowHooks []hooks.AppendRowHook[C]

	// typed
	typedScanHooks      []hooks.TypedScanHook[C]
	typedAppendRowHooks []hooks.TypedAppendRowHook[C]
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

// ==== Typed Field Approach implementation for Generic Column ================

func (tc *TypedColumn[V, C]) TypedScanRow(dest unsafe.Pointer, destTypeID uint8, row int) error {
	for _, h := range tc.typedScanHooks {
		if ok, err := h(tc.col, dest, destTypeID, row); ok {
			return err
		}
	}

	if destTypeID == types.FieldTypeIDAny {
		return tc.ScanRow(*(*any)(dest), row)
	}

	return &ColumnConverterError{
		Op:   "TypedScanRow",
		To:   fmt.Sprintf("Field of type %d", destTypeID),
		From: string(tc.chType),
		Hint: fmt.Sprintf("try using *%s", tc.ScanType()),
	}
}

func (tc *TypedColumn[V, C]) TypedAppendRow(value unsafe.Pointer, valueTypeID uint8) error {
	for _, h := range tc.typedAppendRowHooks {
		if ok, err := h(tc.col, value, valueTypeID); ok {
			return err
		}
	}

	switch valueTypeID {
	case types.FieldTypeIDSQLValuer:
		if value == nil {
			var zero C
			tc.col.Append(zero)
			return nil
		}
		v, err := (*(*driver.Valuer)(value)).Value()
		if err != nil {
			return &ColumnConverterError{
				Op:   "AppendRow",
				To:   string(tc.chType),
				From: fmt.Sprintf("%T", value),
				Hint: "could not get driver.Valuer value",
			}
		}

		switch vv := v.(type) {
		case bool:
			tc.TypedAppendRow(unsafe.Pointer(&vv), types.FieldTypeIDBool)
		case int16:
			tc.TypedAppendRow(unsafe.Pointer(&vv), types.FieldTypeIDInt16)
		case int32:
			tc.TypedAppendRow(unsafe.Pointer(&vv), types.FieldTypeIDInt32)
		case int64:
			tc.TypedAppendRow(unsafe.Pointer(&vv), types.FieldTypeIDInt64)
		case float64:
			tc.TypedAppendRow(unsafe.Pointer(&vv), types.FieldTypeIDFloat64)
		case string:
			tc.TypedAppendRow(unsafe.Pointer(&vv), types.FieldTypeIDString)
		case time.Time:
			tc.TypedAppendRow(unsafe.Pointer(&vv), types.FieldTypeIDTime)
		default:
			return &ColumnConverterError{
				Op:   "TypedAppendRow",
				To:   string(tc.chType),
				From: fmt.Sprintf("Field of type %d", valueTypeID),
				Hint: "unexpected driver.Value type",
			}
		}
	case types.FieldTypeIDAny:
		if value == nil {
			var zero C
			tc.col.Append(zero)
			return nil
		}
		return tc.AppendRow(*(*any)(value))
	}

	return &ColumnConverterError{
		Op:   "TypedAppendRow",
		To:   string(tc.chType),
		From: fmt.Sprintf("Field of type %d", valueTypeID),
	}
}

// ============================================================================
