package column

import (
	"reflect"
	"strings"
	"unsafe"

	"github.com/ClickHouse/ch-go/proto"
)

type Interface interface {
	Name() string
	Type() Type
	Rows() int
	Row(i int, ptr bool) any
	ScanRow(dest any, row int) error
	Append(v any) (nulls []uint8, err error)
	AppendRow(v any) error
	Decode(reader *proto.Reader, rows int) error
	Encode(buffer *proto.Buffer)
	ScanType() reflect.Type
	Reset()

	// Typed Field Approach implementation
	TypedScanRow(dest unsafe.Pointer, destTypeID uint8, row int) error
	TypedAppendRow(value unsafe.Pointer, valueTypeID uint8) error
}

type CustomSerialization interface {
	ReadStatePrefix(*proto.Reader) error
	WriteStatePrefix(*proto.Buffer) error
}

func (t Type) Column(name string, sc *ServerContext) (Interface, error) {
	switch t {
	case "BFloat16":
		return initBFloat16Column(name, t)
	case "Float32":
		return initFloat32Column(name, t)
	case "Float64":
		return initFloat64Column(name, t)
	case "Int8":
		return initInt8Column(name, t)
	case "Int16":
		return initInt16Column(name, t)
	case "Int32":
		return initInt32Column(name, t)
	case "Int64":
		return initInt64Column(name, t)
	case "UInt8":
		return initUInt8Column(name, t)
	case "UInt16":
		return initUInt16Column(name, t)
	case "UInt32":
		return initUInt32Column(name, t)
	case "UInt64":
		return initUInt64Column(name, t)
	case "Int128":
		return initInt128Column(name, t)
	case "UInt128":
		return initUInt128Column(name, t)
	case "Int256":
		return initInt256Column(name, t)
	case "UInt256":
		return initUInt256Column(name, t)
	case "IPv4":
		return initIPv4Column(name, t)
	case "IPv6":
		return initIPv6Column(name, t)
	case "Bool", "Boolean":
		return initBoolColumn(name, t)
	case "Date":
		return initDateColumn(name, t, sc.Timezone)
	case "Date32":
		return initDate32Column(name, t, sc.Timezone)
	case "UUID":
		return initUUIDColumn(name, t)
	case "Nothing":
		return initNothingColumn(name, t)
	case "Ring":
		return initRingColumn(name, t)
	case "Polygon":
		return initPolygonColumn(name, t)
	case "MultiPolygon":
		return initMultiPolygonColumn(name, t)
	case "Point":
		return initPointColumn(name, t)
	case "LineString":
		return initLineStringColumn(name, t)
	case "MultiLineString":
		return initMultiLineStringColumn(name, t)
	case "String":
		return initStringColumn(name, t)
	case "SharedVariant":
		return initStringColumn(name, t)
	case "Time":
		return initTimeColumn(name, t)
	}

	switch strType := string(t); {
	// Map
	case strings.HasPrefix(string(t), "Map("):
		return initMapColumn(name, t, sc)
	// Tuple
	case strings.HasPrefix(string(t), "Tuple("):
		return initTupleColumn(name, t, sc)
	// Variant
	case strings.HasPrefix(string(t), "Variant("):
		return initVariantColumn(name, t, sc)
	// Dynamic
	case strings.HasPrefix(string(t), "Dynamic"):
		return initDynamicColumn(name, t, sc)
	// JSON
	case strings.HasPrefix(string(t), "JSON"):
		return initJSONColumn(name, t, sc)
	// Decimal
	case strings.HasPrefix(string(t), "Decimal("):
		return initDecimalColumn(name, t)
	// Nested
	case strings.HasPrefix(strType, "Nested("):
		return initNestedColumn(name, t, sc)
	// QBit
	case strings.HasPrefix(string(t), "QBit("):
		return initQBitColumn(name, t)
	// Array
	case strings.HasPrefix(string(t), "Array("):
		return initArrayColumn(name, t, sc)
	// Intarval
	case strings.HasPrefix(string(t), "Interval"):
		return initIntervalColumn(name, t)
	// Nullable
	case strings.HasPrefix(string(t), "Nullable"):
		return initNullableColumn(name, t, sc)
	// FixedString
	case strings.HasPrefix(string(t), "FixedString"):
		return initFixedStringColumn(name, t)
	// LowCardinality
	case strings.HasPrefix(string(t), "LowCardinality"):
		return initLowCardinalityColumn(name, t, sc)
	// SimpleAggregateFunction
	case strings.HasPrefix(string(t), "SimpleAggregateFunction"):
		return initSimpleAggregateFunctionColumn(name, t, sc)
	// Enum8
	case strings.HasPrefix(string(t), "Enum8"):
		return initEnum8Column(name, t)
	// Enum16
	case strings.HasPrefix(string(t), "Enum16"):
		return initEnum16Column(name, t)
	// DateTime64
	case strings.HasPrefix(string(t), "DateTime64"):
		return initDateTime64Column(name, t, sc.Timezone)
	// DateTime
	case strings.HasPrefix(strType, "DateTime") && !strings.HasPrefix(strType, "DateTime64"):
		return initDateTimeColumn(name, t, sc.Timezone)
	// Time64
	case strings.HasPrefix(strType, "Time64"):
		return initTime64Column(name, t)
	}

	return nil, &UnsupportedColumnTypeError{t: t}
}
