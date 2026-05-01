package column

import (
	"fmt"
	"math/big"
	"net"
	"net/netip"
	"time"
	"unsafe"

	"github.com/ClickHouse/clickhouse-go/v2/lib/typed-field-column/types"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

func (col *Array) typedAppendRowPlain(value unsafe.Pointer, valueTypeID uint8) error {
	switch valueTypeID {
	case types.FieldTypeIDSQLValuer:
		return typedAppendFromSQLValuer(value, col.TypedAppendRow)
	case types.FieldTypeIDAny:
		return typedAppendFromAny(value, col.AppendRow)
	}

	plainElemTypeID := col.plainElemTypeID

	if plainElemTypeID == 0 || !plainArrayFieldTypeMatches(plainElemTypeID, valueTypeID) {
		return &ColumnConverterError{
			Op:   "typedAppendRowPlain",
			From: string(col.Type()),
			To:   fmt.Sprintf("Field of type %d", valueTypeID),
		}
	}

	if value == nil {
		col.appendOffset(0, 0)
		return nil
	}

	switch valueTypeID {
	case types.FieldTypeIDSliceBool:
		arr := *(*[]bool)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceInt8:
		arr := *(*[]int8)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceInt16:
		arr := *(*[]int16)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceInt32:
		arr := *(*[]int32)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceInt64:
		arr := *(*[]int64)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceUInt8:
		arr := *(*[]uint8)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceUInt16:
		arr := *(*[]uint16)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceUInt32:
		arr := *(*[]uint32)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceUInt64:
		arr := *(*[]uint64)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceFloat32:
		arr := *(*[]float32)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceFloat64:
		arr := *(*[]float64)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceDecimal:
		arr := *(*[]decimal.Decimal)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceBigInt:
		arr := *(*[]*big.Int)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceUUID:
		arr := *(*[]uuid.UUID)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceNetIP:
		arr := *(*[]net.IP)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceNetIPAddr:
		arr := *(*[]netip.Addr)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceTime:
		arr := *(*[]time.Time)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceDuration:
		arr := *(*[]time.Duration)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceString:
		arr := *(*[]string)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	case types.FieldTypeIDSliceByteSlices:
		arr := *(*[][]byte)(value)
		col.appendOffset(0, uint64(len(arr)))
		for i := range arr {
			if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
				return err
			}
		}
	default:
		return &ColumnConverterError{
			Op:   "TypedAppendRow",
			To:   string(col.Type()),
			From: fmt.Sprintf("Field of type %d", valueTypeID),
		}
	}
	return nil
}
