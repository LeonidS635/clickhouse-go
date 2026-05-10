package column

import (
	"database/sql"
	"reflect"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column/hooks"
)

type (
	BFloat16 = TypedColumn[float32, float32]
	Float32  = TypedColumn[float32, float32]
	Float64  = TypedColumn[float64, float64]
	Int8     = TypedColumn[int8, int8]
	Int16    = TypedColumn[int16, int16]
	Int32    = TypedColumn[int32, int32]
	Int64    = TypedColumn[int64, int64]
	UInt8    = TypedColumn[uint8, uint8]
	UInt16   = TypedColumn[uint16, uint16]
	UInt32   = TypedColumn[uint32, uint32]
	UInt64   = TypedColumn[uint64, uint64]
)

// BFloat16
func initBFloat16Column(name string, t Type) (*BFloat16, error) {
	return &BFloat16{
		name:   name,
		chType: t,
		col:    &proto.ColBFloat16{},
		scanHooks: []hooks.ScanHook[float32]{
			hooks.DefaultScanHook[float32](hooks.DefaultRowFn),
			hooks.SQLScanHook[float32, float32](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[float32]{
			hooks.DefaultAppendHook[float32](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[float32]{
			hooks.DefaultAppendRowHook[float32](hooks.DefaultAppendRowFn),
			reflectionBasedAppendRowHook[float32],
		},
	}, nil
}

// Float32
func initFloat32Column(name string, t Type) (*Float32, error) {
	return &Float32{
		name:   name,
		chType: t,
		col:    &proto.ColFloat32{},
		scanHooks: []hooks.ScanHook[float32]{
			hooks.DefaultScanHook[float32](hooks.DefaultRowFn),
			hooks.SQLScanHook[float32, float32](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[float32]{
			hooks.DefaultAppendHook[float32](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[float32]{
			hooks.DefaultAppendRowHook[float32](hooks.DefaultAppendRowFn),
			reflectionBasedAppendRowHook[float32],
		},
	}, nil
}

// Float64
func initFloat64Column(name string, t Type) (*Float64, error) {
	return &Float64{
		name:   name,
		chType: t,
		col:    &proto.ColFloat64{},
		scanHooks: []hooks.ScanHook[float64]{
			hooks.DefaultScanHook[float64](hooks.DefaultRowFn),
			hooks.SQLNullScanHook[float64, sql.NullFloat64](hooks.DefaultRowFn),
			hooks.SQLScanHook[float64, float64](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[float64]{
			hooks.DefaultAppendHook[float64](hooks.DefaultAppendFn),
			hooks.SQLNullAppendHook[float64, sql.NullFloat64](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[float64]{
			hooks.DefaultAppendRowHook[float64](hooks.DefaultAppendRowFn),
			hooks.SQLNullAppendRowHook[float64, sql.NullFloat64](hooks.DefaultAppendRowFn),
			reflectionBasedAppendRowHook[float64],
		},
	}, nil
}

// Int8
func initInt8Column(name string, t Type) (*Int8, error) {
	return &Int8{
		name:   name,
		chType: t,
		col:    &proto.ColInt8{},
		scanHooks: []hooks.ScanHook[int8]{
			hooks.DefaultScanHook[int8](hooks.DefaultRowFn),
			hooks.DefaultScanHook[bool, int8](int8BoolRowFn),
			hooks.SQLScanHook[int8, int8](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[int8]{
			hooks.DefaultAppendHook[int8](hooks.DefaultAppendFn),
			hooks.DefaultAppendHook[bool, int8](int8BoolAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[int8]{
			hooks.DefaultAppendRowHook[int8](hooks.DefaultAppendRowFn),
			hooks.DefaultAppendRowHook[bool, int8](int8BoolAppendRowFn),
			reflectionBasedAppendRowHook[int8],
		},
	}, nil
}

// Int16
func initInt16Column(name string, t Type) (*Int16, error) {
	return &Int16{
		name:   name,
		chType: t,
		col:    &proto.ColInt16{},
		scanHooks: []hooks.ScanHook[int16]{
			hooks.DefaultScanHook[int16](hooks.DefaultRowFn),
			hooks.SQLNullScanHook[int16, sql.NullInt16](hooks.DefaultRowFn),
			hooks.SQLScanHook[int16, int16](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[int16]{
			hooks.DefaultAppendHook[int16](hooks.DefaultAppendFn),
			hooks.SQLNullAppendHook[int16, sql.NullInt16](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[int16]{
			hooks.DefaultAppendRowHook[int16](hooks.DefaultAppendRowFn),
			hooks.SQLNullAppendRowHook[int16, sql.NullInt16](hooks.DefaultAppendRowFn),
			reflectionBasedAppendRowHook[int16],
		},
	}, nil
}

// Int32
func initInt32Column(name string, t Type) (*Int32, error) {
	return &Int32{
		name:   name,
		chType: t,
		col:    &proto.ColInt32{},
		scanHooks: []hooks.ScanHook[int32]{
			hooks.DefaultScanHook[int32](hooks.DefaultRowFn),
			hooks.SQLNullScanHook[int32, sql.NullInt32](hooks.DefaultRowFn),
			hooks.SQLScanHook[int32, int32](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[int32]{
			hooks.DefaultAppendHook[int32](hooks.DefaultAppendFn),
			hooks.SQLNullAppendHook[int32, sql.NullInt32](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[int32]{
			hooks.DefaultAppendRowHook[int32](hooks.DefaultAppendRowFn),
			hooks.SQLNullAppendRowHook[int32, sql.NullInt32](hooks.DefaultAppendRowFn),
			reflectionBasedAppendRowHook[int32],
		},
	}, nil
}

// Int64
func initInt64Column(name string, t Type) (*Int64, error) {
	col := &proto.ColInt64{}
	return &Int64{
		name:   name,
		chType: t,
		col:    col,
		scanHooks: []hooks.ScanHook[int64]{
			hooks.DefaultScanHook[int64](hooks.DefaultRowFn),
			hooks.DefaultScanHook[time.Duration](int64TimeDurationRowFn),
			hooks.SQLNullScanHook[int64, sql.NullInt64](hooks.DefaultRowFn),
			hooks.SQLScanHook[int64, int64](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[int64]{
			hooks.DefaultAppendHook[int64](hooks.DefaultAppendFn),
			hooks.DefaultAppendHook[time.Duration, int64](int64TimeDurationAppendFn),
			hooks.SQLNullAppendHook[int64, sql.NullInt64](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[int64]{
			hooks.DefaultAppendRowHook[int64](hooks.DefaultAppendRowFn),
			hooks.DefaultAppendRowHook[time.Duration, int64](int64TimeDurationAppendRowFn),
			hooks.SQLNullAppendRowHook[int64, sql.NullInt64](hooks.DefaultAppendRowFn),
			reflectionBasedAppendRowHook[int64],
		},
	}, nil
}

// UInt8
func initUInt8Column(name string, t Type) (*UInt8, error) {
	return &UInt8{
		name:   name,
		chType: t,
		col:    &proto.ColUInt8{},
		scanHooks: []hooks.ScanHook[uint8]{
			hooks.DefaultScanHook[uint8](hooks.DefaultRowFn),
			hooks.DefaultScanHook[bool, uint8](int8BoolRowFn),
			hooks.SQLScanHook[uint8, uint8](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[uint8]{
			hooks.DefaultAppendHook[uint8](hooks.DefaultAppendFn),
			hooks.DefaultAppendHook[bool, uint8](int8BoolAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[uint8]{
			hooks.DefaultAppendRowHook[uint8](hooks.DefaultAppendRowFn),
			hooks.DefaultAppendRowHook[bool, uint8](int8BoolAppendRowFn),
			reflectionBasedAppendRowHook[uint8],
		},
	}, nil
}

// UInt16
func initUInt16Column(name string, t Type) (*UInt16, error) {
	return &UInt16{
		name:   name,
		chType: t,
		col:    &proto.ColUInt16{},
		scanHooks: []hooks.ScanHook[uint16]{
			hooks.DefaultScanHook[uint16](hooks.DefaultRowFn),
			hooks.SQLScanHook[uint16, uint16](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[uint16]{
			hooks.DefaultAppendHook[uint16](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[uint16]{
			hooks.DefaultAppendRowHook[uint16](hooks.DefaultAppendRowFn),
			reflectionBasedAppendRowHook[uint16],
		},
	}, nil
}

// UInt32
func initUInt32Column(name string, t Type) (*UInt32, error) {
	return &UInt32{
		name:   name,
		chType: t,
		col:    &proto.ColUInt32{},
		scanHooks: []hooks.ScanHook[uint32]{
			hooks.DefaultScanHook[uint32](hooks.DefaultRowFn),
			hooks.SQLScanHook[uint32, uint32](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[uint32]{
			hooks.DefaultAppendHook[uint32](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[uint32]{
			hooks.DefaultAppendRowHook[uint32](hooks.DefaultAppendRowFn),
			reflectionBasedAppendRowHook[uint32],
		},
	}, nil
}

// UInt64
func initUInt64Column(name string, t Type) (*UInt64, error) {
	return &UInt64{
		name:   name,
		chType: t,
		col:    &proto.ColUInt64{},
		scanHooks: []hooks.ScanHook[uint64]{
			hooks.DefaultScanHook[uint64](hooks.DefaultRowFn),
			hooks.SQLScanHook[uint64, uint64](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[uint64]{
			hooks.DefaultAppendHook[uint64](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[uint64]{
			hooks.DefaultAppendRowHook[uint64](hooks.DefaultAppendRowFn),
			reflectionBasedAppendRowHook[uint64],
		},
	}, nil
}

// ==== Reflection-based append hook ==

func reflectionBasedAppendRowHook[T any](col proto.ColumnOf[T], value any) (bool, error) {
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

func int8BoolAppendRowFn[T int8 | uint8](col proto.ColumnOf[T], value bool) error {
	if value {
		col.Append(1)
	} else {
		col.Append(0)
	}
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

func int64TimeDurationAppendRowFn(col proto.ColumnOf[int64], value time.Duration) error {
	col.Append(int64(value))
	return nil
}
