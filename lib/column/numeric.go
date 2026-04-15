package column

import (
	"database/sql"
	"reflect"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column/hooks"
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
			hooks.DefaultHook[float32](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.Hook[float32]{
				AppendRowHook: reflectionBasedAppendHook[float32],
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
			hooks.DefaultHook[float32](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.Hook[float32]{
				AppendRowHook: reflectionBasedAppendHook[float32],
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
			hooks.DefaultHook[float64](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.SQLNullHook[float64, sql.NullFloat64](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.Hook[float64]{
				AppendRowHook: reflectionBasedAppendHook[float64],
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
			hooks.DefaultHook[int8](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.DefaultHook[bool, int8](int8BoolRowFn, int8BoolAppendFn),
			hooks.Hook[int8]{
				AppendRowHook: reflectionBasedAppendHook[int8],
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
			hooks.DefaultHook[int16](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.SQLNullHook[int16, sql.NullInt16](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.Hook[int16]{
				AppendRowHook: reflectionBasedAppendHook[int16],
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
			hooks.DefaultHook[int32](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.SQLNullHook[int32, sql.NullInt32](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.Hook[int32]{
				AppendRowHook: reflectionBasedAppendHook[int32],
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
			hooks.DefaultHook[int64](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.DefaultHook[time.Duration, int64](int64TimeDurationRowFn, int64TimeDurationAppendFn),
			hooks.SQLNullHook[int64, sql.NullInt64](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.Hook[int64]{
				AppendRowHook: reflectionBasedAppendHook[int64],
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
			hooks.DefaultHook[uint8](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.DefaultHook[bool, uint8](int8BoolRowFn, int8BoolAppendFn),
			hooks.Hook[uint8]{
				AppendRowHook: reflectionBasedAppendHook[uint8],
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
			hooks.DefaultHook[uint16](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.Hook[uint16]{
				AppendRowHook: reflectionBasedAppendHook[uint16],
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
			hooks.DefaultHook[uint32](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.Hook[uint32]{
				AppendRowHook: reflectionBasedAppendHook[uint32],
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
			hooks.DefaultHook[uint64](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.Hook[uint64]{
				AppendRowHook: reflectionBasedAppendHook[uint64],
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
