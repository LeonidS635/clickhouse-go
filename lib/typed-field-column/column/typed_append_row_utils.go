package column

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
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

func typedAppendFromSQLValuer(value unsafe.Pointer, typedAppend func(unsafe.Pointer, uint8) error) error {
	if value == nil {
		return typedAppend(nil, types.FieldTypeIDUnknown)
	}
	valuer := *(*driver.Valuer)(value)
	if valuer == nil {
		return typedAppend(nil, types.FieldTypeIDUnknown)
	}
	v, err := valuer.Value()
	if err != nil {
		return err
	}

	// driver.Value is exactly one of: nil, bool, int64, float64, string, []byte, time.Time.
	switch tv := v.(type) {
	case nil:
		return typedAppend(nil, types.FieldTypeIDUnknown)
	case bool:
		return typedAppend(unsafe.Pointer(&tv), types.FieldTypeIDBool)
	case int64:
		return typedAppend(unsafe.Pointer(&tv), types.FieldTypeIDInt64)
	case float64:
		return typedAppend(unsafe.Pointer(&tv), types.FieldTypeIDFloat64)
	case string:
		return typedAppend(unsafe.Pointer(&tv), types.FieldTypeIDString)
	case []byte:
		return typedAppend(unsafe.Pointer(&tv), types.FieldTypeIDSliceByte)
	case time.Time:
		return typedAppend(unsafe.Pointer(&tv), types.FieldTypeIDTime)
	default:
		return fmt.Errorf("unexpected driver.Value type %T", v)
	}
}

func typedAppendFromAny(value unsafe.Pointer, appendAny func(any) error) error {
	if value == nil {
		return appendAny(nil)
	}
	return appendAny(*(*any)(value))
}

func typedAppendAsAny(value unsafe.Pointer, valueTypeID uint8, appendAny func(any) error) error {
	if value == nil {
		return appendAny(nil)
	}
	v, ok := typedValueAsAny(value, valueTypeID)
	if !ok {
		return fmt.Errorf("unexpected value type ID %d", valueTypeID)
	}
	return appendAny(v)
}

func asInt64(value unsafe.Pointer, valueTypeID uint8) (int64, bool) {
	if value == nil {
		return 0, true
	}
	switch valueTypeID {
	case types.FieldTypeIDInt8:
		return int64(*(*int8)(value)), true
	case types.FieldTypeIDInt16:
		return int64(*(*int16)(value)), true
	case types.FieldTypeIDInt32:
		return int64(*(*int32)(value)), true
	case types.FieldTypeIDInt64:
		return *(*int64)(value), true
	case types.FieldTypeIDUInt8:
		return int64(*(*uint8)(value)), true
	case types.FieldTypeIDUInt16:
		return int64(*(*uint16)(value)), true
	case types.FieldTypeIDUInt32:
		return int64(*(*uint32)(value)), true
	case types.FieldTypeIDUInt64:
		return int64(*(*uint64)(value)), true
	case types.FieldTypeIDFloat32:
		return int64(*(*float32)(value)), true
	case types.FieldTypeIDFloat64:
		return int64(*(*float64)(value)), true
	case types.FieldTypeIDDuration:
		return int64(*(*time.Duration)(value)), true
	default:
		return 0, false
	}
}

func asFloat64(value unsafe.Pointer, valueTypeID uint8) (float64, bool) {
	if value == nil {
		return 0, true
	}
	switch valueTypeID {
	case types.FieldTypeIDInt8:
		return float64(*(*int8)(value)), true
	case types.FieldTypeIDInt16:
		return float64(*(*int16)(value)), true
	case types.FieldTypeIDInt32:
		return float64(*(*int32)(value)), true
	case types.FieldTypeIDInt64:
		return float64(*(*int64)(value)), true
	case types.FieldTypeIDUInt8:
		return float64(*(*uint8)(value)), true
	case types.FieldTypeIDUInt16:
		return float64(*(*uint16)(value)), true
	case types.FieldTypeIDUInt32:
		return float64(*(*uint32)(value)), true
	case types.FieldTypeIDUInt64:
		return float64(*(*uint64)(value)), true
	case types.FieldTypeIDFloat32:
		return float64(*(*float32)(value)), true
	case types.FieldTypeIDFloat64:
		return float64(*(*float64)(value)), true
	case types.FieldTypeIDDuration:
		return float64(*(*time.Duration)(value)), true
	default:
		return 0, false
	}
}

func typedValueAsAny(value unsafe.Pointer, valueTypeID uint8) (any, bool) {
	if value == nil {
		return nil, true
	}
	switch valueTypeID {
	case types.FieldTypeIDBool:
		return *(*bool)(value), true
	case types.FieldTypeIDInt8:
		return *(*int8)(value), true
	case types.FieldTypeIDInt16:
		return *(*int16)(value), true
	case types.FieldTypeIDInt32:
		return *(*int32)(value), true
	case types.FieldTypeIDInt64:
		return *(*int64)(value), true
	case types.FieldTypeIDUInt8:
		return *(*uint8)(value), true
	case types.FieldTypeIDUInt16:
		return *(*uint16)(value), true
	case types.FieldTypeIDUInt32:
		return *(*uint32)(value), true
	case types.FieldTypeIDUInt64:
		return *(*uint64)(value), true
	case types.FieldTypeIDFloat32:
		return *(*float32)(value), true
	case types.FieldTypeIDFloat64:
		return *(*float64)(value), true
	case types.FieldTypeIDDecimal:
		return *(*decimal.Decimal)(value), true
	case types.FieldTypeIDBigInt:
		return *(*big.Int)(value), true
	case types.FieldTypeIDUUID:
		return *(*uuid.UUID)(value), true
	case types.FieldTypeIDNetIP:
		return *(*net.IP)(value), true
	case types.FieldTypeIDNetIPAddr:
		return *(*netip.Addr)(value), true
	case types.FieldTypeIDBytes16:
		return *(*[16]byte)(value), true
	case types.FieldTypeIDSQLNullBool:
		return *(*sql.NullBool)(value), true
	case types.FieldTypeIDSQLNullInt16:
		return *(*sql.NullInt16)(value), true
	case types.FieldTypeIDSQLNullInt32:
		return *(*sql.NullInt32)(value), true
	case types.FieldTypeIDSQLNullInt64:
		return *(*sql.NullInt64)(value), true
	case types.FieldTypeIDSQLNullFloat64:
		return *(*sql.NullFloat64)(value), true
	case types.FieldTypeIDSQLNullTime:
		return *(*sql.NullTime)(value), true
	case types.FieldTypeIDSQLNullString:
		return *(*sql.NullString)(value), true
	case types.FieldTypeIDTime:
		return *(*time.Time)(value), true
	case types.FieldTypeIDDuration:
		return *(*time.Duration)(value), true
	case types.FieldTypeIDString:
		return *(*string)(value), true
	case types.FieldTypeIDJSONRawMessage:
		return *(*json.RawMessage)(value), true
	case types.FieldTypeIDPoint:
		return *(*orb.Point)(value), true
	case types.FieldTypeIDRing:
		return *(*orb.Ring)(value), true
	case types.FieldTypeIDPolygon:
		return *(*orb.Polygon)(value), true
	case types.FieldTypeIDMultiPolygon:
		return *(*orb.MultiPolygon)(value), true
	case types.FieldTypeIDLineString:
		return *(*orb.LineString)(value), true
	case types.FieldTypeIDMultiLineString:
		return *(*orb.MultiLineString)(value), true
	case types.FieldTypeIDDynamic:
		return *(*chcol.Dynamic)(value), true
	case types.FieldTypeIDVariant:
		return *(*chcol.Variant)(value), true
	case types.FieldTypeIDSliceBool:
		return *(*[]bool)(value), true
	case types.FieldTypeIDSliceByte:
		return *(*[]byte)(value), true
	case types.FieldTypeIDSliceInt8:
		return *(*[]int8)(value), true
	case types.FieldTypeIDSliceInt16:
		return *(*[]int16)(value), true
	case types.FieldTypeIDSliceInt32:
		return *(*[]int32)(value), true
	case types.FieldTypeIDSliceInt64:
		return *(*[]int64)(value), true
	case types.FieldTypeIDSliceUInt8:
		return *(*[]uint8)(value), true
	case types.FieldTypeIDSliceUInt16:
		return *(*[]uint16)(value), true
	case types.FieldTypeIDSliceUInt32:
		return *(*[]uint32)(value), true
	case types.FieldTypeIDSliceUInt64:
		return *(*[]uint64)(value), true
	case types.FieldTypeIDSliceFloat32:
		return *(*[]float32)(value), true
	case types.FieldTypeIDSliceFloat64:
		return *(*[]float64)(value), true
	case types.FieldTypeIDSliceDecimal:
		return *(*[]decimal.Decimal)(value), true
	case types.FieldTypeIDSliceBigInt:
		return *(*[]*big.Int)(value), true
	case types.FieldTypeIDSliceUUID:
		return *(*[]uuid.UUID)(value), true
	case types.FieldTypeIDSliceNetIP:
		return *(*[]net.IP)(value), true
	case types.FieldTypeIDSliceNetIPAddr:
		return *(*[]netip.Addr)(value), true
	case types.FieldTypeIDSliceTime:
		return *(*[]time.Time)(value), true
	case types.FieldTypeIDSliceDuration:
		return *(*[]time.Duration)(value), true
	case types.FieldTypeIDSliceString:
		return *(*[]string)(value), true
	case types.FieldTypeIDSliceByteSlices:
		return *(*[][]byte)(value), true
	default:
		return nil, false
	}
}
