package hooks

import (
	"encoding"
	"fmt"
	"unsafe"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

// ==== fmt.Stringer ==================

func StringerAppendRowHook[C any](
	appendRowFn func(col proto.ColumnOf[C], value string) error,
) AppendRowHook[C] {
	return func(col proto.ColumnOf[C], value any) (bool, error) {
		if v, ok := value.(fmt.Stringer); ok {
			return true, appendRowFn(col, v.String())
		}
		return false, nil
	}
}

func StringerTypedAppendRowHook[C any](
	appendRowFn func(col proto.ColumnOf[C], value string) error,
) TypedAppendRowHook[C] {
	return func(col proto.ColumnOf[C], value unsafe.Pointer, valueTypeID uint8) (bool, error) {
		if valueTypeID == types.FieldTypeIDStringer {
			return true, appendRowFn(col, (*(*fmt.Stringer)(value)).String())
		}
		return false, nil
	}
}

// ==== encoding.Binary{Marshaler, Unmarshaler} ====

func BinaryUnmarshalerScanHook[C any](
	rowFn func(col proto.ColumnOf[C], row int) []byte,
) ScanHook[C] {
	return func(col proto.ColumnOf[C], dest any, row int) (bool, error) {
		if d, ok := dest.(encoding.BinaryUnmarshaler); ok {
			return true, d.UnmarshalBinary(rowFn(col, row))
		}
		return false, nil
	}
}

func BinaryUnmarshalerTypedScanHook[C any](
	rowFn func(col proto.ColumnOf[C], row int) []byte,
) TypedScanHook[C] {
	return func(col proto.ColumnOf[C], dest unsafe.Pointer, destTypeID uint8, row int) (bool, error) {
		if destTypeID == types.FieldTypeIDBinaryUnmarshaler {
			return true, (*(*encoding.BinaryUnmarshaler)(dest)).UnmarshalBinary(rowFn(col, row))
		}
		return false, nil
	}
}

func BinaryMarshalerAppendRowHook[C any](
	appendRowFn func(col proto.ColumnOf[C], value []byte) error,
) AppendRowHook[C] {
	return func(col proto.ColumnOf[C], value any) (bool, error) {
		if v, ok := value.(encoding.BinaryMarshaler); ok {
			data, err := v.MarshalBinary()
			if err != nil {
				return true, err
			}
			return true, appendRowFn(col, data)
		}
		return false, nil
	}
}

func BinaryMarshalerTypedAppendRowHook[C any](
	appendRowFn func(col proto.ColumnOf[C], value []byte) error,
) TypedAppendRowHook[C] {
	return func(col proto.ColumnOf[C], value unsafe.Pointer, valueTypeID uint8) (bool, error) {
		if valueTypeID == types.FieldTypeIDBinaryMarshaler {
			data, err := (*(*encoding.BinaryMarshaler)(value)).MarshalBinary()
			if err != nil {
				return true, err
			}
			return true, appendRowFn(col, data)
		}
		return false, nil
	}
}
