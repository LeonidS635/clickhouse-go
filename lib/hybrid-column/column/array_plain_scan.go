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

func (col *Array) setPlainArrayFastPath() {
	col.plainElemTypeID = 0
	if col.depth != 1 {
		return
	}
	switch col.values.Type() {
	case "Bool":
		col.plainElemTypeID = types.FieldTypeIDBool
	case "Int8":
		col.plainElemTypeID = types.FieldTypeIDInt8
	case "Int16":
		col.plainElemTypeID = types.FieldTypeIDInt16
	case "Int32":
		col.plainElemTypeID = types.FieldTypeIDInt32
	case "Int64":
		col.plainElemTypeID = types.FieldTypeIDInt64
	case "UInt8":
		col.plainElemTypeID = types.FieldTypeIDUInt8
	case "UInt16":
		col.plainElemTypeID = types.FieldTypeIDUInt16
	case "UInt32":
		col.plainElemTypeID = types.FieldTypeIDUInt32
	case "UInt64":
		col.plainElemTypeID = types.FieldTypeIDUInt64
	case "BFloat16", "Float32":
		col.plainElemTypeID = types.FieldTypeIDFloat32
	case "Float64":
		col.plainElemTypeID = types.FieldTypeIDFloat64
	case "Date", "Date32", "DateTime", "DateTime64":
		col.plainElemTypeID = types.FieldTypeIDTime
	case "Time", "Time64":
		col.plainElemTypeID = types.FieldTypeIDDuration
	case "String", "Enum8", "Enum16", "Interval":
		col.plainElemTypeID = types.FieldTypeIDString
	case "FixedString":
		col.plainElemTypeID = types.FieldTypeIDSliceByte
	case "UUID":
		col.plainElemTypeID = types.FieldTypeIDUUID
	case "IPv4":
		col.plainElemTypeID = types.FieldTypeIDNetIP
	case "IPv6":
		col.plainElemTypeID = types.FieldTypeIDNetIP
	case "Decimal":
		col.plainElemTypeID = types.FieldTypeIDDecimal
	case "Int128", "Int256", "UInt128", "UInt256":
		col.plainElemTypeID = types.FieldTypeIDBigInt
	}
}

func (col *Array) flatOffsetRange(row int) (start, end uint64) {
	off := col.offsets[0]
	end = off.values.typedColumn.col.Row(row)
	if row > 0 {
		start = off.values.typedColumn.col.Row(row - 1)
	}
	return start, end
}

func plainArrayFieldTypeMatches(plainElemTypeID, destTypeID uint8) bool {
	switch plainElemTypeID {
	case types.FieldTypeIDBool:
		return destTypeID == types.FieldTypeIDSliceBool
	case types.FieldTypeIDInt8:
		return destTypeID == types.FieldTypeIDSliceInt8
	case types.FieldTypeIDInt16:
		return destTypeID == types.FieldTypeIDSliceInt16
	case types.FieldTypeIDInt32:
		return destTypeID == types.FieldTypeIDSliceInt32
	case types.FieldTypeIDInt64:
		return destTypeID == types.FieldTypeIDSliceInt64
	case types.FieldTypeIDUInt8:
		return destTypeID == types.FieldTypeIDSliceUInt8
	case types.FieldTypeIDUInt16:
		return destTypeID == types.FieldTypeIDSliceUInt16
	case types.FieldTypeIDUInt32:
		return destTypeID == types.FieldTypeIDSliceUInt32
	case types.FieldTypeIDUInt64:
		return destTypeID == types.FieldTypeIDSliceUInt64
	case types.FieldTypeIDFloat32:
		return destTypeID == types.FieldTypeIDSliceFloat32
	case types.FieldTypeIDFloat64:
		return destTypeID == types.FieldTypeIDSliceFloat64
	case types.FieldTypeIDDecimal:
		return destTypeID == types.FieldTypeIDSliceDecimal
	case types.FieldTypeIDBigInt:
		return destTypeID == types.FieldTypeIDSliceBigInt
	case types.FieldTypeIDUUID:
		return destTypeID == types.FieldTypeIDSliceUUID
	case types.FieldTypeIDNetIP:
		return destTypeID == types.FieldTypeIDSliceNetIP || destTypeID == types.FieldTypeIDSliceNetIPAddr
	case types.FieldTypeIDTime:
		return destTypeID == types.FieldTypeIDSliceTime
	case types.FieldTypeIDDuration:
		return destTypeID == types.FieldTypeIDSliceDuration
	case types.FieldTypeIDString:
		return destTypeID == types.FieldTypeIDSliceString
	case types.FieldTypeIDSliceByte:
		return destTypeID == types.FieldTypeIDSliceByteSlices
	default:
		return false
	}
}

func fillSlice[V any](col Interface, valueTypeID uint8, start uint64, n int) []V {
	out := make([]V, n)
	for i := 0; i < n; i++ {
		col.TypedScanRow(unsafe.Pointer(&out[i]), valueTypeID, int(start)+i)
	}
	return out
}

func (c *Array) typedScanRowPlain(dest unsafe.Pointer, destTypeID uint8, row int) error {
	if destTypeID == types.FieldTypeIDAny {
		return c.ScanRow(*(*any)(dest), row)
	}
	if c.plainElemTypeID == 0 || !plainArrayFieldTypeMatches(c.plainElemTypeID, destTypeID) {
		return &ColumnConverterError{
			Op:   "typedScanRowPlain",
			From: string(c.Type()),
			To:   fmt.Sprintf("Field of type %d", destTypeID),
		}
	}

	start, end := c.flatOffsetRange(row)
	n := int(end - start)
	if n < 0 {
		return fmt.Errorf("%s: invalid array offsets", c.name)
	}

	switch destTypeID {
	case types.FieldTypeIDSliceBool:
		*(*[]bool)(dest) = fillSlice[bool](c.values, types.FieldTypeIDBool, start, n)
	case types.FieldTypeIDSliceInt8:
		*(*[]int8)(dest) = fillSlice[int8](c.values, types.FieldTypeIDInt8, start, n)
	case types.FieldTypeIDSliceInt16:
		*(*[]int16)(dest) = fillSlice[int16](c.values, types.FieldTypeIDInt16, start, n)
	case types.FieldTypeIDSliceInt32:
		*(*[]int32)(dest) = fillSlice[int32](c.values, types.FieldTypeIDInt32, start, n)
	case types.FieldTypeIDSliceInt64:
		*(*[]int64)(dest) = fillSlice[int64](c.values, types.FieldTypeIDInt64, start, n)
	case types.FieldTypeIDSliceUInt8:
		*(*[]uint8)(dest) = fillSlice[uint8](c.values, types.FieldTypeIDUInt8, start, n)
	case types.FieldTypeIDSliceUInt16:
		*(*[]uint16)(dest) = fillSlice[uint16](c.values, types.FieldTypeIDUInt16, start, n)
	case types.FieldTypeIDSliceUInt32:
		*(*[]uint32)(dest) = fillSlice[uint32](c.values, types.FieldTypeIDUInt32, start, n)
	case types.FieldTypeIDSliceUInt64:
		*(*[]uint64)(dest) = fillSlice[uint64](c.values, types.FieldTypeIDUInt64, start, n)
	case types.FieldTypeIDSliceFloat32:
		*(*[]float32)(dest) = fillSlice[float32](c.values, types.FieldTypeIDFloat32, start, n)
	case types.FieldTypeIDSliceFloat64:
		*(*[]float64)(dest) = fillSlice[float64](c.values, types.FieldTypeIDFloat64, start, n)
	case types.FieldTypeIDSliceDecimal:
		*(*[]decimal.Decimal)(dest) = fillSlice[decimal.Decimal](c.values, types.FieldTypeIDDecimal, start, n)
	case types.FieldTypeIDSliceBigInt:
		*(*[]*big.Int)(dest) = fillSlice[*big.Int](c.values, types.FieldTypeIDBigInt, start, n)
	case types.FieldTypeIDSliceUUID:
		*(*[]uuid.UUID)(dest) = fillSlice[uuid.UUID](c.values, types.FieldTypeIDUUID, start, n)
	case types.FieldTypeIDSliceNetIP:
		*(*[]net.IP)(dest) = fillSlice[net.IP](c.values, types.FieldTypeIDNetIP, start, n)
	case types.FieldTypeIDSliceNetIPAddr:
		*(*[]netip.Addr)(dest) = fillSlice[netip.Addr](c.values, types.FieldTypeIDNetIPAddr, start, n)
	case types.FieldTypeIDSliceTime:
		*(*[]time.Time)(dest) = fillSlice[time.Time](c.values, types.FieldTypeIDTime, start, n)
	case types.FieldTypeIDSliceDuration:
		*(*[]time.Duration)(dest) = fillSlice[time.Duration](c.values, types.FieldTypeIDDuration, start, n)
	case types.FieldTypeIDSliceString:
		*(*[]string)(dest) = fillSlice[string](c.values, types.FieldTypeIDString, start, n)
	case types.FieldTypeIDSliceByteSlices:
		*(*[][]byte)(dest) = fillSlice[[]byte](c.values, types.FieldTypeIDSliceByteSlices, start, n)
	default:
		return &ColumnConverterError{
			Op:   "typedScanRowPlain",
			From: string(c.Type()),
			To:   fmt.Sprintf("Field of type %d", destTypeID),
		}
	}

	return nil
}
