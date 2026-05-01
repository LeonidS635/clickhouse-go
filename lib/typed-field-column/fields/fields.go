package fields

import (
	"database/sql"
	"database/sql/driver"
	"encoding"
	"encoding/json"
	"math/big"
	"net"
	"net/netip"
	"time"
	"unsafe"

	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
	"github.com/ClickHouse/clickhouse-go/v2/lib/typed-field-column/types"
	"github.com/google/uuid"
	"github.com/paulmach/orb"
	"github.com/shopspring/decimal"
)

// ==== ScanField ===============================

type ScanField struct {
	TypeID uint8
	Ptr    unsafe.Pointer
}

// ===== AppendField ============================

type AppendField struct {
	TypeID uint8
	Ptr    unsafe.Pointer
}

// ===== field[T] ===============================

type field[T any] struct {
	typeID uint8
}

func (f field[T]) Into(dest *T) ScanField {
	return ScanField{
		TypeID: f.typeID,
		Ptr:    unsafe.Pointer(dest),
	}
}

func (f field[T]) IntoPtr(dest **T) ScanField {
	val := new(T)
	*dest = val
	return ScanField{
		TypeID: f.typeID,
		Ptr:    unsafe.Pointer(val),
	}
}

func (f field[T]) From(value T) AppendField {
	return AppendField{
		TypeID: f.typeID,
		Ptr:    unsafe.Pointer(&value),
	}
}

func (f field[T]) FromPtr(value *T) AppendField {
	return AppendField{
		TypeID: f.typeID,
		Ptr:    unsafe.Pointer(value),
	}
}

var (
	Bool   = field[bool]{typeID: types.FieldTypeIDBool}
	Int8   = field[int8]{typeID: types.FieldTypeIDInt8}
	Int16  = field[int16]{typeID: types.FieldTypeIDInt16}
	Int32  = field[int32]{typeID: types.FieldTypeIDInt32}
	Int64  = field[int64]{typeID: types.FieldTypeIDInt64}
	UInt8  = field[uint8]{typeID: types.FieldTypeIDUInt8}
	UInt16 = field[uint16]{typeID: types.FieldTypeIDUInt16}
	UInt32 = field[uint32]{typeID: types.FieldTypeIDUInt32}
	UInt64 = field[uint64]{typeID: types.FieldTypeIDUInt64}

	Float32 = field[float32]{typeID: types.FieldTypeIDFloat32}
	Float64 = field[float64]{typeID: types.FieldTypeIDFloat64}
	Decimal = field[decimal.Decimal]{typeID: types.FieldTypeIDDecimal}
	BigInt  = field[big.Int]{typeID: types.FieldTypeIDBigInt}

	UUID      = field[uuid.UUID]{typeID: types.FieldTypeIDUUID}
	NetIP     = field[net.IP]{typeID: types.FieldTypeIDNetIP}
	NetIPAddr = field[netip.Addr]{typeID: types.FieldTypeIDNetIPAddr}
	Bytes16   = field[[16]byte]{typeID: types.FieldTypeIDBytes16}

	SQLNullBool    = field[sql.NullBool]{typeID: types.FieldTypeIDSQLNullBool}
	SQLNullInt16   = field[sql.NullInt16]{typeID: types.FieldTypeIDSQLNullInt16}
	SQLNullInt32   = field[sql.NullInt32]{typeID: types.FieldTypeIDSQLNullInt32}
	SQLNullInt64   = field[sql.NullInt64]{typeID: types.FieldTypeIDSQLNullInt64}
	SQLNullFloat64 = field[sql.NullFloat64]{typeID: types.FieldTypeIDSQLNullFloat64}
	SQLNullTime    = field[sql.NullTime]{typeID: types.FieldTypeIDSQLNullTime}
	SQLNullString  = field[sql.NullString]{typeID: types.FieldTypeIDSQLNullString}

	Time     = field[time.Time]{typeID: types.FieldTypeIDTime}
	Duration = field[time.Duration]{typeID: types.FieldTypeIDDuration}

	String = field[string]{typeID: types.FieldTypeIDString}

	JSONRawMessage = field[json.RawMessage]{typeID: types.FieldTypeIDJSONRawMessage}

	Point           = field[orb.Point]{typeID: types.FieldTypeIDPoint}
	Ring            = field[orb.Ring]{typeID: types.FieldTypeIDRing}
	Polygon         = field[orb.Polygon]{typeID: types.FieldTypeIDPolygon}
	MultiPolygon    = field[orb.MultiPolygon]{typeID: types.FieldTypeIDMultiPolygon}
	LineString      = field[orb.LineString]{typeID: types.FieldTypeIDLineString}
	MultiLineString = field[orb.MultiLineString]{typeID: types.FieldTypeIDMultiLineString}

	Dynamic = field[chcol.Dynamic]{typeID: types.FieldTypeIDDynamic}
	Variant = field[chcol.Variant]{typeID: types.FieldTypeIDVariant}

	SliceBool   = field[[]bool]{typeID: types.FieldTypeIDSliceBool}
	SliceByte   = field[[]byte]{typeID: types.FieldTypeIDSliceByte}
	SliceInt8   = field[[]int8]{typeID: types.FieldTypeIDSliceInt8}
	SliceInt16  = field[[]int16]{typeID: types.FieldTypeIDSliceInt16}
	SliceInt32  = field[[]int32]{typeID: types.FieldTypeIDSliceInt32}
	SliceInt64  = field[[]int64]{typeID: types.FieldTypeIDSliceInt64}
	SliceUInt8  = field[[]uint8]{typeID: types.FieldTypeIDSliceUInt8}
	SliceUInt16 = field[[]uint16]{typeID: types.FieldTypeIDSliceUInt16}
	SliceUInt32 = field[[]uint32]{typeID: types.FieldTypeIDSliceUInt32}
	SliceUInt64 = field[[]uint64]{typeID: types.FieldTypeIDSliceUInt64}

	SliceFloat32 = field[[]float32]{typeID: types.FieldTypeIDSliceFloat32}
	SliceFloat64 = field[[]float64]{typeID: types.FieldTypeIDSliceFloat64}

	SliceDecimal = field[[]decimal.Decimal]{typeID: types.FieldTypeIDSliceDecimal}
	SliceBigInt  = field[[]*big.Int]{typeID: types.FieldTypeIDSliceBigInt}

	SliceUUID      = field[[]uuid.UUID]{typeID: types.FieldTypeIDSliceUUID}
	SliceNetIP     = field[[]net.IP]{typeID: types.FieldTypeIDSliceNetIP}
	SliceNetIPAddr = field[[]netip.Addr]{typeID: types.FieldTypeIDSliceNetIPAddr}

	SliceTime     = field[[]time.Time]{typeID: types.FieldTypeIDSliceTime}
	SliceDuration = field[[]time.Duration]{typeID: types.FieldTypeIDSliceDuration}

	SliceString     = field[[]string]{typeID: types.FieldTypeIDSliceString}
	SliceByteSlices = field[[][]byte]{typeID: types.FieldTypeIDSliceByteSlices}
)

// ===== interface field ========================

type interfaceField[T any] struct {
	typeID uint8
}

func (f interfaceField[T]) Into(dest T) ScanField {
	return ScanField{
		TypeID: f.typeID,
		Ptr:    unsafe.Pointer(&dest),
	}
}

func (f interfaceField[T]) IntoPtr(dest *T) ScanField {
	return ScanField{
		TypeID: f.typeID,
		Ptr:    unsafe.Pointer(dest),
	}
}

func (f interfaceField[T]) From(value T) AppendField {
	return AppendField{
		TypeID: f.typeID,
		Ptr:    unsafe.Pointer(&value),
	}
}

func (f interfaceField[T]) FromPtr(value *T) AppendField {
	return AppendField{
		TypeID: f.typeID,
		Ptr:    unsafe.Pointer(value),
	}
}

var (
	BinaryUnmarshaler = interfaceField[encoding.BinaryUnmarshaler]{typeID: types.FieldTypeIDBinaryUnmarshaler}
	SQLScanner        = interfaceField[sql.Scanner]{typeID: types.FieldTypeIDSQLScanner}
	SQLValuer         = interfaceField[driver.Valuer]{typeID: types.FieldTypeIDSQLValuer}
	Any               = interfaceField[any]{typeID: types.FieldTypeIDAny}
)
