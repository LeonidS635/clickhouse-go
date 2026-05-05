package column

import (
	"database/sql"
	"reflect"
	"time"
	"unsafe"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type (
	BFloat16 = Column[float32, float32]
	Float32  = Column[float32, float32]
	Float64  = Column[float64, float64]
	Int8     = Column[int8, int8]
	Int16    = Column[int16, int16]
	Int32    = Column[int32, int32]
	Int64    = Column[int64, int64]
	UInt8    = Column[uint8, uint8]
	UInt16   = Column[uint16, uint16]
	UInt32   = Column[uint32, uint32]
	UInt64   = Column[uint64, uint64]
)

func initBFloat16Column(name string, t Type) (*BFloat16, error) {
	typedCol := getBFloat16TypedColumn()
	return &BFloat16{name: name, type_: t, typedColumn: typedCol}, nil
}

func initFloat32Column(name string, t Type) (*Float32, error) {
	typedCol := getFloat32TypedColumn()
	return &Float32{name: name, type_: t, typedColumn: typedCol}, nil
}

func initFloat64Column(name string, t Type) (*Float64, error) {
	typedCol := getFloat64TypedColumn()
	return &Float64{name: name, type_: t, typedColumn: typedCol}, nil
}

func initInt8Column(name string, t Type) (*Int8, error) {
	typedCol := getInt8TypedColumn()
	return &Int8{name: name, type_: t, typedColumn: typedCol}, nil
}

func initInt16Column(name string, t Type) (*Int16, error) {
	typedCol := getInt16TypedColumn()
	return &Int16{name: name, type_: t, typedColumn: typedCol}, nil
}

func initInt32Column(name string, t Type) (*Int32, error) {
	typedCol := getInt32TypedColumn()
	return &Int32{name: name, type_: t, typedColumn: typedCol}, nil
}

func initInt64Column(name string, t Type) (*Int64, error) {
	typedCol := getInt64TypedColumn()
	return &Int64{name: name, type_: t, typedColumn: typedCol}, nil
}

func initUInt8Column(name string, t Type) (*UInt8, error) {
	typedCol := getUInt8TypedColumn()
	return &UInt8{name: name, type_: t, typedColumn: typedCol}, nil
}

func initUInt16Column(name string, t Type) (*UInt16, error) {
	typedCol := getUInt16TypedColumn()
	return &UInt16{name: name, type_: t, typedColumn: typedCol}, nil
}

func initUInt32Column(name string, t Type) (*UInt32, error) {
	typedCol := getUInt32TypedColumn()
	return &UInt32{name: name, type_: t, typedColumn: typedCol}, nil
}

func initUInt64Column(name string, t Type) (*UInt64, error) {
	typedCol := getUInt64TypedColumn()
	return &UInt64{name: name, type_: t, typedColumn: typedCol}, nil
}

// BFloat16
func getBFloat16TypedColumn() typedColumn[float32, float32] {
	return typedColumn[float32, float32]{
		col: &proto.ColBFloat16{},
		hooks: []hooks.Hook[float32]{
			hooks.DefaultHook[float32](types.FieldTypeIDFloat32, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			{
				AppendRowHook:      reflectionBasedAppendHook[float32],
				TypedAppendRowHook: typedFieldAppendHookFloat[float32],
			},
		},
		rowFn: hooks.DefaultRowFn[float32],
	}
}

// Float32
func getFloat32TypedColumn() typedColumn[float32, float32] {
	return typedColumn[float32, float32]{
		col: &proto.ColFloat32{},
		hooks: []hooks.Hook[float32]{
			hooks.DefaultHook[float32](types.FieldTypeIDFloat32, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			{
				AppendRowHook:      reflectionBasedAppendHook[float32],
				TypedAppendRowHook: typedFieldAppendHookFloat[float32],
			},
		},
		rowFn: hooks.DefaultRowFn[float32],
	}
}

// Float64
func getFloat64TypedColumn() typedColumn[float64, float64] {
	return typedColumn[float64, float64]{
		col: &proto.ColFloat64{},
		hooks: []hooks.Hook[float64]{
			hooks.DefaultHook[float64](types.FieldTypeIDFloat64, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.SQLNullHook[float64, sql.NullFloat64](types.FieldTypeIDFloat64, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			{
				AppendRowHook:      reflectionBasedAppendHook[float64],
				TypedAppendRowHook: typedFieldAppendHookFloat[float64],
			},
		},
		rowFn: hooks.DefaultRowFn[float64],
	}
}

// Int8
func getInt8TypedColumn() typedColumn[int8, int8] {
	return typedColumn[int8, int8]{
		col: &proto.ColInt8{},
		hooks: []hooks.Hook[int8]{
			hooks.DefaultHook[int8](types.FieldTypeIDInt8, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.DefaultHook[bool, int8](types.FieldTypeIDBool, int8BoolRowFn, int8BoolAppendFn),
			{
				AppendRowHook:      reflectionBasedAppendHook[int8],
				TypedAppendRowHook: typedFieldAppendHookInt[int8],
			},
		},
		rowFn: hooks.DefaultRowFn[int8],
	}
}

// Int16
func getInt16TypedColumn() typedColumn[int16, int16] {
	return typedColumn[int16, int16]{
		col: &proto.ColInt16{},
		hooks: []hooks.Hook[int16]{
			hooks.DefaultHook[int16](types.FieldTypeIDInt16, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.SQLNullHook[int16, sql.NullInt16](types.FieldTypeIDInt16, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			{
				AppendRowHook:      reflectionBasedAppendHook[int16],
				TypedAppendRowHook: typedFieldAppendHookInt[int16],
			},
		},
		rowFn: hooks.DefaultRowFn[int16],
	}
}

// Int32
func getInt32TypedColumn() typedColumn[int32, int32] {
	return typedColumn[int32, int32]{
		col: &proto.ColInt32{},
		hooks: []hooks.Hook[int32]{
			hooks.DefaultHook[int32](types.FieldTypeIDInt32, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.SQLNullHook[int32, sql.NullInt32](types.FieldTypeIDInt32, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			{
				AppendRowHook:      reflectionBasedAppendHook[int32],
				TypedAppendRowHook: typedFieldAppendHookInt[int32],
			},
		},
		rowFn: hooks.DefaultRowFn[int32],
	}
}

// Int64
func getInt64TypedColumn() typedColumn[int64, int64] {
	return typedColumn[int64, int64]{
		col: &proto.ColInt64{},
		hooks: []hooks.Hook[int64]{
			hooks.DefaultHook[int64](types.FieldTypeIDInt64, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.DefaultHook(types.FieldTypeIDDuration, int64TimeDurationRowFn, int64TimeDurationAppendFn),
			hooks.SQLNullHook[int64, sql.NullInt64](types.FieldTypeIDInt64, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			{
				AppendRowHook:      reflectionBasedAppendHook[int64],
				TypedAppendRowHook: typedFieldAppendHookInt[int64],
			},
		},
		rowFn: hooks.DefaultRowFn[int64],
	}
}

// UInt8
func getUInt8TypedColumn() typedColumn[uint8, uint8] {
	return typedColumn[uint8, uint8]{
		col: &proto.ColUInt8{},
		hooks: []hooks.Hook[uint8]{
			hooks.DefaultHook[uint8](types.FieldTypeIDUInt8, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.DefaultHook[bool, uint8](types.FieldTypeIDBool, int8BoolRowFn, int8BoolAppendFn),
			{
				AppendRowHook:      reflectionBasedAppendHook[uint8],
				TypedAppendRowHook: typedFieldAppendHookInt[uint8],
			},
		},
		rowFn: hooks.DefaultRowFn[uint8],
	}
}

// UInt16
func getUInt16TypedColumn() typedColumn[uint16, uint16] {
	return typedColumn[uint16, uint16]{
		col: &proto.ColUInt16{},
		hooks: []hooks.Hook[uint16]{
			hooks.DefaultHook[uint16](types.FieldTypeIDUInt16, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			{
				AppendRowHook:      reflectionBasedAppendHook[uint16],
				TypedAppendRowHook: typedFieldAppendHookInt[uint16],
			},
		},
		rowFn: hooks.DefaultRowFn[uint16],
	}
}

// UInt32
func getUInt32TypedColumn() typedColumn[uint32, uint32] {
	return typedColumn[uint32, uint32]{
		col: &proto.ColUInt32{},
		hooks: []hooks.Hook[uint32]{
			hooks.DefaultHook[uint32](types.FieldTypeIDUInt32, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			{
				AppendRowHook:      reflectionBasedAppendHook[uint32],
				TypedAppendRowHook: typedFieldAppendHookInt[uint32],
			},
		},
		rowFn: hooks.DefaultRowFn[uint32],
	}
}

// UInt64
func getUInt64TypedColumn() typedColumn[uint64, uint64] {
	return typedColumn[uint64, uint64]{
		col: &proto.ColUInt64{},
		hooks: []hooks.Hook[uint64]{
			hooks.DefaultHook[uint64](types.FieldTypeIDUInt64, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			{
				AppendRowHook:      reflectionBasedAppendHook[uint64],
				TypedAppendRowHook: typedFieldAppendHookInt[uint64],
			},
		},
		rowFn: hooks.DefaultRowFn[uint64],
	}
}

// ==== Reflection-based append hook ==

func reflectionBasedAppendHook[T any](col proto.ColumnOf[T], value any) (bool, error) {
	colScanType := reflect.TypeFor[T]()
	if rv := reflect.ValueOf(value); rv.Kind() == colScanType.Kind() || rv.CanConvert(colScanType) {
		col.Append(rv.Convert(colScanType).Interface().(T))
		return true, nil
	}
	return false, nil
}

// ==== Typed-field append hook =======

func typedFieldAppendHookFloat[T float32 | float64](col proto.ColumnOf[T], value unsafe.Pointer, valueTypeID uint8) (bool, error) {
	if v, ok := asFloat64(value, valueTypeID); ok {
		col.Append(T(v))
		return true, nil
	}
	return false, nil
}

func typedFieldAppendHookInt[T int8 | int16 | int32 | int64 | uint8 | uint16 | uint32 | uint64](col proto.ColumnOf[T], value unsafe.Pointer, valueTypeID uint8) (bool, error) {
	if v, ok := asInt64(value, valueTypeID); ok {
		col.Append(T(v))
		return true, nil
	}
	return false, nil
}

// ==== (U)Int8/Bool fn ===============

func int8BoolRowFn[T int8 | uint8](col proto.ColumnOf[T], row int) bool {
	return col.Row(row) != 0
}

func int8BoolAppendFn[T int8 | uint8](col proto.ColumnOf[T], values ...bool) error {
	ints := make([]T, len(values))
	for i := range values {
		if values[i] {
			ints[i] = 1
		}
	}
	col.AppendArr(ints)
	return nil
}

// ==== Int64/Duration fn =============

func int64TimeDurationRowFn(col proto.ColumnOf[int64], row int) time.Duration {
	return time.Duration(col.Row(row))
}

func int64TimeDurationAppendFn(col proto.ColumnOf[int64], values ...time.Duration) error {
	ints := make([]int64, len(values))
	for i := range values {
		ints[i] = int64(values[i])
	}
	col.AppendArr(ints)
	return nil
}

// ==== Typed Field utils ==============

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
