package column

import (
	"fmt"
	"math/big"
	"net"
	"net/netip"
	"time"
	"unsafe"

	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

func appendSlice[V any](col *Array, value unsafe.Pointer, plainElemTypeID uint8) error {
	arr := *(*[]V)(value)
	col.appendOffset(0, uint64(len(arr)))
	for i := range arr {
		if err := col.values.TypedAppendRow(unsafe.Pointer(&arr[i]), plainElemTypeID); err != nil {
			return err
		}
	}
	return nil
}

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
		return appendSlice[bool](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceInt8:
		return appendSlice[int8](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceInt16:
		return appendSlice[int16](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceInt32:
		return appendSlice[int32](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceInt64:
		return appendSlice[int64](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceUInt8:
		return appendSlice[uint8](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceUInt16:
		return appendSlice[uint16](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceUInt32:
		return appendSlice[uint32](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceUInt64:
		return appendSlice[uint64](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceFloat32:
		return appendSlice[float32](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceFloat64:
		return appendSlice[float64](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceDecimal:
		return appendSlice[decimal.Decimal](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceBigInt:
		return appendSlice[*big.Int](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceUUID:
		return appendSlice[uuid.UUID](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceNetIP:
		return appendSlice[net.IP](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceNetIPAddr:
		return appendSlice[netip.Addr](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceTime:
		return appendSlice[time.Time](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceDuration:
		return appendSlice[time.Duration](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceString:
		return appendSlice[string](col, value, plainElemTypeID)
	case types.FieldTypeIDSliceByteSlices:
		return appendSlice[[]byte](col, value, plainElemTypeID)
	default:
		return &ColumnConverterError{
			Op:   "TypedAppendRow",
			To:   string(col.Type()),
			From: fmt.Sprintf("Field of type %d", valueTypeID),
		}
	}
}
