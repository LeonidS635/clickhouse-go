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

func (col *Array) setPlainArrayFastPath() {
	col.plainElemTypeID = 0
	if col.depth != 1 {
		return
	}
	switch col.values.(type) {
	case *Bool:
		col.plainElemTypeID = types.FieldTypeIDBool
	case *Int8:
		col.plainElemTypeID = types.FieldTypeIDInt8
	case *Int16:
		col.plainElemTypeID = types.FieldTypeIDInt16
	case *Int32:
		col.plainElemTypeID = types.FieldTypeIDInt32
	case *Int64:
		col.plainElemTypeID = types.FieldTypeIDInt64
	case *UInt8:
		col.plainElemTypeID = types.FieldTypeIDUInt8
	case *UInt16:
		col.plainElemTypeID = types.FieldTypeIDUInt16
	case *UInt32:
		col.plainElemTypeID = types.FieldTypeIDUInt32
	case *UInt64:
		col.plainElemTypeID = types.FieldTypeIDUInt64
	case *BFloat16, *Float32:
		col.plainElemTypeID = types.FieldTypeIDFloat32
	case *Float64:
		col.plainElemTypeID = types.FieldTypeIDFloat64
	case *Date, *Date32, *DateTime, *DateTime64:
		col.plainElemTypeID = types.FieldTypeIDTime
	case *Time, *Time64:
		col.plainElemTypeID = types.FieldTypeIDDuration
	case *String, *Enum8, *Enum16, *Interval:
		col.plainElemTypeID = types.FieldTypeIDString
	case *FixedString:
		col.plainElemTypeID = types.FieldTypeIDSliceByte
	case *UUID:
		col.plainElemTypeID = types.FieldTypeIDUUID
	case *IPv4:
		col.plainElemTypeID = types.FieldTypeIDNetIP
	case *IPv6:
		col.plainElemTypeID = types.FieldTypeIDNetIP
	case *Decimal:
		col.plainElemTypeID = types.FieldTypeIDDecimal
	case *BigInt:
		col.plainElemTypeID = types.FieldTypeIDBigInt
	}
}

func (col *Array) flatOffsetRange(row int) (start, end uint64) {
	off := col.offsets[0]
	end = off.values.col.Row(row)
	if row > 0 {
		start = off.values.col.Row(row - 1)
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

	switch base := c.values.(type) {
	case *Bool:
		out := make([]bool, n)
		for i := 0; i < n; i++ {
			out[i] = base.col.Row(int(start) + i)
		}
		*(*[]bool)(dest) = out
	case *Int8:
		out := make([]int8, n)
		for i := 0; i < n; i++ {
			out[i] = base.col.Row(int(start) + i)
		}
		*(*[]int8)(dest) = out
	case *Int16:
		out := make([]int16, n)
		for i := 0; i < n; i++ {
			out[i] = base.col.Row(int(start) + i)
		}
		*(*[]int16)(dest) = out
	case *Int32:
		out := make([]int32, n)
		for i := 0; i < n; i++ {
			out[i] = base.col.Row(int(start) + i)
		}
		*(*[]int32)(dest) = out
	case *Int64:
		out := make([]int64, n)
		for i := 0; i < n; i++ {
			out[i] = base.col.Row(int(start) + i)
		}
		*(*[]int64)(dest) = out
	case *UInt8:
		out := make([]uint8, n)
		for i := 0; i < n; i++ {
			out[i] = base.col.Row(int(start) + i)
		}
		*(*[]uint8)(dest) = out
	case *UInt16:
		out := make([]uint16, n)
		for i := 0; i < n; i++ {
			out[i] = base.col.Row(int(start) + i)
		}
		*(*[]uint16)(dest) = out
	case *UInt32:
		out := make([]uint32, n)
		for i := 0; i < n; i++ {
			out[i] = base.col.Row(int(start) + i)
		}
		*(*[]uint32)(dest) = out
	case *UInt64:
		out := make([]uint64, n)
		for i := 0; i < n; i++ {
			out[i] = base.col.Row(int(start) + i)
		}
		*(*[]uint64)(dest) = out
	case *BFloat16:
		out := make([]float32, n)
		for i := 0; i < n; i++ {
			out[i] = base.col.Row(int(start) + i)
		}
		*(*[]float32)(dest) = out
	case *Float32:
		out := make([]float32, n)
		for i := 0; i < n; i++ {
			out[i] = base.col.Row(int(start) + i)
		}
		*(*[]float32)(dest) = out
	case *Float64:
		out := make([]float64, n)
		for i := 0; i < n; i++ {
			out[i] = base.col.Row(int(start) + i)
		}
		*(*[]float64)(dest) = out
	case *Decimal:
		out := make([]decimal.Decimal, n)
		for i := 0; i < n; i++ {
			out[i] = *base.row(int(start) + i)
		}
		*(*[]decimal.Decimal)(dest) = out
	case *BigInt:
		out := make([]*big.Int, n)
		for i := 0; i < n; i++ {
			v := base.row(int(start) + i)
			if v != nil {
				out[i] = new(big.Int).Set(v)
			}
		}
		*(*[]*big.Int)(dest) = out
	case *UUID:
		out := make([]uuid.UUID, n)
		for i := 0; i < n; i++ {
			out[i] = base.row(int(start) + i)
		}
		*(*[]uuid.UUID)(dest) = out
	case *IPv4:
		switch destTypeID {
		case types.FieldTypeIDSliceNetIP:
			out := make([]net.IP, n)
			for i := 0; i < n; i++ {
				ip := base.row(int(start) + i)
				cp := make(net.IP, len(ip))
				copy(cp, ip)
				out[i] = cp
			}
			*(*[]net.IP)(dest) = out
		case types.FieldTypeIDSliceNetIPAddr:
			out := make([]netip.Addr, n)
			for i := 0; i < n; i++ {
				out[i] = base.rowAddr(int(start) + i)
			}
			*(*[]netip.Addr)(dest) = out
		}
	case *IPv6:
		switch destTypeID {
		case types.FieldTypeIDSliceNetIP:
			out := make([]net.IP, n)
			for i := 0; i < n; i++ {
				ip := base.row(int(start) + i)
				cp := make(net.IP, len(ip))
				copy(cp, ip)
				out[i] = cp
			}
			*(*[]net.IP)(dest) = out
		case types.FieldTypeIDSliceNetIPAddr:
			out := make([]netip.Addr, n)
			for i := 0; i < n; i++ {
				out[i] = base.rowAddr(int(start) + i)
			}
			*(*[]netip.Addr)(dest) = out
		}
	case *Date:
		out := make([]time.Time, n)
		for i := 0; i < n; i++ {
			out[i] = base.row(int(start) + i)
		}
		*(*[]time.Time)(dest) = out
	case *Date32:
		out := make([]time.Time, n)
		for i := 0; i < n; i++ {
			out[i] = base.row(int(start) + i)
		}
		*(*[]time.Time)(dest) = out
	case *DateTime:
		out := make([]time.Time, n)
		for i := 0; i < n; i++ {
			out[i] = base.row(int(start) + i)
		}
		*(*[]time.Time)(dest) = out
	case *DateTime64:
		out := make([]time.Time, n)
		for i := 0; i < n; i++ {
			out[i] = base.row(int(start) + i)
		}
		*(*[]time.Time)(dest) = out
	case *Time:
		out := make([]time.Duration, n)
		for i := 0; i < n; i++ {
			out[i] = base.row(int(start) + i)
		}
		*(*[]time.Duration)(dest) = out
	case *Time64:
		out := make([]time.Duration, n)
		for i := 0; i < n; i++ {
			out[i] = base.row(int(start) + i)
		}
		*(*[]time.Duration)(dest) = out
	case *String:
		out := make([]string, n)
		for i := 0; i < n; i++ {
			out[i] = base.col.Row(int(start) + i)
		}
		*(*[]string)(dest) = out
	case *Enum8:
		out := make([]string, n)
		for i := 0; i < n; i++ {
			out[i] = base.vi[base.col.Row(int(start)+i)]
		}
		*(*[]string)(dest) = out
	case *Enum16:
		out := make([]string, n)
		for i := 0; i < n; i++ {
			out[i] = base.vi[base.col.Row(int(start)+i)]
		}
		*(*[]string)(dest) = out
	case *Interval:
		out := make([]string, n)
		for i := 0; i < n; i++ {
			out[i] = base.row(int(start) + i)
		}
		*(*[]string)(dest) = out
	case *FixedString:
		out := make([][]byte, n)
		for i := 0; i < n; i++ {
			b := base.row(int(start) + i)
			cp := make([]byte, len(b))
			copy(cp, b)
			out[i] = cp
		}
		*(*[][]byte)(dest) = out
	default:
		return &ColumnConverterError{
			Op:   "typedScanRowPlain",
			From: string(c.Type()),
			To:   fmt.Sprintf("Field of type %d", destTypeID),
		}
	}
	return nil
}
