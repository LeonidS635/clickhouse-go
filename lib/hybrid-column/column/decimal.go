package column

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"

	"github.com/shopspring/decimal"
)

type (
	Decimal32  = decimalColumnWrapper[proto.Decimal32]
	Decimal64  = decimalColumnWrapper[proto.Decimal64]
	Decimal128 = decimalColumnWrapper[proto.Decimal128]
	Decimal256 = decimalColumnWrapper[proto.Decimal256]
)

func initDecimalColumn(name string, t Type) (Interface, error) {
	params := strings.Split(t.params(), ",")
	if len(params) != 2 {
		return nil, fmt.Errorf("invalid Decimal format: '%s'", t)
	}
	params[0] = strings.TrimSpace(params[0])
	params[1] = strings.TrimSpace(params[1])

	var precision, scale int
	var err error

	if precision, err = strconv.Atoi(params[0]); err != nil {
		return nil, fmt.Errorf("'%s' is not Decimal type: %s", t, err)
	} else if precision < 1 {
		return nil, errors.New("wrong precision of Decimal type")
	}

	if scale, err = strconv.Atoi(params[1]); err != nil {
		return nil, fmt.Errorf("'%s' is not Decimal type: %s", t, err)
	} else if scale < 0 || scale > precision {
		return nil, errors.New("wrong scale of Decimal type")
	}

	switch {
	case precision <= 9:
		return &Decimal32{
			scale:     scale,
			precision: precision,
			TypedColumn: TypedColumn[decimal.Decimal, proto.Decimal32]{
				name:   name,
				chType: t,
				col:    &proto.ColDecimal32{},
				scanHooks: []hooks.ScanHook[proto.Decimal32]{
					hooks.DefaultScanHook[decimal.Decimal](decimalDecimal32RowFn(scale)),
					hooks.SQLScanHook[decimal.Decimal, proto.Decimal32](decimalDecimal32RowFn(scale)),
				},
				appendHooks: []hooks.AppendHook[proto.Decimal32]{
					hooks.DefaultAppendHook[decimal.Decimal](decimalDecimal32AppendFn(scale)),
					hooks.DefaultAppendHook[string](decimalStringAppendFn(decimalDecimal32AppendFn(scale))),
				},
				appendRowHooks: []hooks.AppendRowHook[proto.Decimal32]{
					hooks.DefaultAppendRowHook[decimal.Decimal](decimalDecimal32AppendRowFn(scale)),
					hooks.DefaultAppendRowHook[string](decimalStringAppendRowFn(decimalDecimal32AppendRowFn(scale))),
				},
				// typed
				typedScanHooks: []hooks.TypedScanHook[proto.Decimal32]{
					hooks.DefaultTypedScanHook[decimal.Decimal](types.FieldTypeIDDecimal, decimalDecimal32RowFn(scale)),
					hooks.SQLTypedScanHook[decimal.Decimal, proto.Decimal32](types.FieldTypeIDDecimal, decimalDecimal32RowFn(scale)),
				},
				typedAppendRowHooks: []hooks.TypedAppendRowHook[proto.Decimal32]{
					hooks.DefaultTypedAppendRowHook[decimal.Decimal](types.FieldTypeIDDecimal, decimalDecimal32AppendRowFn(scale)),
					hooks.DefaultTypedAppendRowHook[string](types.FieldTypeIDString, decimalStringAppendRowFn(decimalDecimal32AppendRowFn(scale))),
				},
			},
		}, nil
	case precision <= 18:
		return &Decimal64{
			scale:     scale,
			precision: precision,
			TypedColumn: TypedColumn[decimal.Decimal, proto.Decimal64]{
				name:   name,
				chType: t,
				col:    &proto.ColDecimal64{},
				scanHooks: []hooks.ScanHook[proto.Decimal64]{
					hooks.DefaultScanHook[decimal.Decimal](decimalDecimal64RowFn(scale)),
					hooks.SQLScanHook[decimal.Decimal, proto.Decimal64](decimalDecimal64RowFn(scale)),
				},
				appendHooks: []hooks.AppendHook[proto.Decimal64]{
					hooks.DefaultAppendHook[decimal.Decimal](decimalDecimal64AppendFn(scale)),
					hooks.DefaultAppendHook[string](decimalStringAppendFn(decimalDecimal64AppendFn(scale))),
				},
				appendRowHooks: []hooks.AppendRowHook[proto.Decimal64]{
					hooks.DefaultAppendRowHook[decimal.Decimal](decimalDecimal64AppendRowFn(scale)),
					hooks.DefaultAppendRowHook[string](decimalStringAppendRowFn(decimalDecimal64AppendRowFn(scale))),
				},
				// typed
				typedScanHooks: []hooks.TypedScanHook[proto.Decimal64]{
					hooks.DefaultTypedScanHook[decimal.Decimal](types.FieldTypeIDDecimal, decimalDecimal64RowFn(scale)),
					hooks.SQLTypedScanHook[decimal.Decimal, proto.Decimal64](types.FieldTypeIDDecimal, decimalDecimal64RowFn(scale)),
				},
				typedAppendRowHooks: []hooks.TypedAppendRowHook[proto.Decimal64]{
					hooks.DefaultTypedAppendRowHook[decimal.Decimal](types.FieldTypeIDDecimal, decimalDecimal64AppendRowFn(scale)),
					hooks.DefaultTypedAppendRowHook[string](types.FieldTypeIDString, decimalStringAppendRowFn(decimalDecimal64AppendRowFn(scale))),
				},
			},
		}, nil
	case precision <= 38:
		return &Decimal128{
			scale:     scale,
			precision: precision,
			TypedColumn: TypedColumn[decimal.Decimal, proto.Decimal128]{
				name:   name,
				chType: t,
				col:    &proto.ColDecimal128{},
				scanHooks: []hooks.ScanHook[proto.Decimal128]{
					hooks.DefaultScanHook[decimal.Decimal](decimalDecimal128RowFn(scale)),
					hooks.SQLScanHook[decimal.Decimal, proto.Decimal128](decimalDecimal128RowFn(scale)),
				},
				appendHooks: []hooks.AppendHook[proto.Decimal128]{
					hooks.DefaultAppendHook[decimal.Decimal](decimalDecimal128AppendFn(scale)),
					hooks.DefaultAppendHook[string](decimalStringAppendFn(decimalDecimal128AppendFn(scale))),
				},
				appendRowHooks: []hooks.AppendRowHook[proto.Decimal128]{
					hooks.DefaultAppendRowHook[decimal.Decimal](decimalDecimal128AppendRowFn(scale)),
					hooks.DefaultAppendRowHook[string](decimalStringAppendRowFn(decimalDecimal128AppendRowFn(scale))),
				},
				// typed
				typedScanHooks: []hooks.TypedScanHook[proto.Decimal128]{
					hooks.DefaultTypedScanHook[decimal.Decimal](types.FieldTypeIDDecimal, decimalDecimal128RowFn(scale)),
					hooks.SQLTypedScanHook[decimal.Decimal, proto.Decimal128](types.FieldTypeIDDecimal, decimalDecimal128RowFn(scale)),
				},
				typedAppendRowHooks: []hooks.TypedAppendRowHook[proto.Decimal128]{
					hooks.DefaultTypedAppendRowHook[decimal.Decimal](types.FieldTypeIDDecimal, decimalDecimal128AppendRowFn(scale)),
					hooks.DefaultTypedAppendRowHook[string](types.FieldTypeIDString, decimalStringAppendRowFn(decimalDecimal128AppendRowFn(scale))),
				},
			},
		}, nil
	default:
		return &Decimal256{
			scale:     scale,
			precision: precision,
			TypedColumn: TypedColumn[decimal.Decimal, proto.Decimal256]{
				name:   name,
				chType: t,
				col:    &proto.ColDecimal256{},
				scanHooks: []hooks.ScanHook[proto.Decimal256]{
					hooks.DefaultScanHook[decimal.Decimal](decimalDecimal256RowFn(scale)),
					hooks.SQLScanHook[decimal.Decimal, proto.Decimal256](decimalDecimal256RowFn(scale)),
				},
				appendHooks: []hooks.AppendHook[proto.Decimal256]{
					hooks.DefaultAppendHook[decimal.Decimal](decimalDecimal256AppendFn(scale)),
					hooks.DefaultAppendHook[string](decimalStringAppendFn(decimalDecimal256AppendFn(scale))),
				},
				appendRowHooks: []hooks.AppendRowHook[proto.Decimal256]{
					hooks.DefaultAppendRowHook[decimal.Decimal](decimalDecimal256AppendRowFn(scale)),
					hooks.DefaultAppendRowHook[string](decimalStringAppendRowFn(decimalDecimal256AppendRowFn(scale))),
				},
				// typed
				typedScanHooks: []hooks.TypedScanHook[proto.Decimal256]{
					hooks.DefaultTypedScanHook[decimal.Decimal](types.FieldTypeIDDecimal, decimalDecimal256RowFn(scale)),
					hooks.SQLTypedScanHook[decimal.Decimal, proto.Decimal256](types.FieldTypeIDDecimal, decimalDecimal256RowFn(scale)),
				},
				typedAppendRowHooks: []hooks.TypedAppendRowHook[proto.Decimal256]{
					hooks.DefaultTypedAppendRowHook[decimal.Decimal](types.FieldTypeIDDecimal, decimalDecimal256AppendRowFn(scale)),
					hooks.DefaultTypedAppendRowHook[string](types.FieldTypeIDString, decimalStringAppendRowFn(decimalDecimal256AppendRowFn(scale))),
				},
			},
		}, nil
	}
}

// ==== Decimal column wrapper ========

type decimalColumnWrapper[T proto.Decimal32 | proto.Decimal64 | proto.Decimal128 | proto.Decimal256] struct {
	scale     int
	precision int

	TypedColumn[decimal.Decimal, T]
}

func (c *decimalColumnWrapper[T]) Scale() int64 {
	return int64(c.scale)
}

func (c *decimalColumnWrapper[T]) Precision() int64 {
	return int64(c.precision)
}

// ==== Decimal row fn ================

func decimalDecimal32RowFn(scale int) func(col proto.ColumnOf[proto.Decimal32], row int) decimal.Decimal {
	return func(col proto.ColumnOf[proto.Decimal32], row int) decimal.Decimal {
		value := col.Row(row)
		return decimal.New(int64(value), int32(-scale))
	}
}

func decimalDecimal64RowFn(scale int) func(col proto.ColumnOf[proto.Decimal64], row int) decimal.Decimal {
	return func(col proto.ColumnOf[proto.Decimal64], row int) decimal.Decimal {
		value := col.Row(row)
		return decimal.New(int64(value), int32(-scale))
	}
}

func decimalDecimal128RowFn(scale int) func(col proto.ColumnOf[proto.Decimal128], row int) decimal.Decimal {
	return func(col proto.ColumnOf[proto.Decimal128], row int) decimal.Decimal {
		value := col.Row(row)
		b := make([]byte, 16)
		binary.LittleEndian.PutUint64(b[0:64/8], value.Low)
		binary.LittleEndian.PutUint64(b[64/8:128/8], value.High)
		bv := rawToBigInt(b, true)
		return decimal.NewFromBigInt(&bv, int32(-scale))
	}
}

func decimalDecimal256RowFn(scale int) func(col proto.ColumnOf[proto.Decimal256], row int) decimal.Decimal {
	return func(col proto.ColumnOf[proto.Decimal256], row int) decimal.Decimal {
		value := col.Row(row)
		b := make([]byte, 32)
		binary.LittleEndian.PutUint64(b[0:64/8], value.Low.Low)
		binary.LittleEndian.PutUint64(b[64/8:128/8], value.Low.High)
		binary.LittleEndian.PutUint64(b[128/8:192/8], value.High.Low)
		binary.LittleEndian.PutUint64(b[192/8:256/8], value.High.High)
		bv := rawToBigInt(b, true)
		return decimal.NewFromBigInt(&bv, int32(-scale))
	}
}

// ==== Decimal append fn ================

func decimalDecimal32AppendFn(scale int) func(col proto.ColumnOf[proto.Decimal32], values ...decimal.Decimal) error {
	return func(col proto.ColumnOf[proto.Decimal32], values ...decimal.Decimal) error {
		parts := make([]proto.Decimal32, len(values))
		for i, v := range values {
			parts[i] = proto.Decimal32(uint32(decimal.NewFromBigInt(v.Coefficient(), v.Exponent()+int32(scale)).IntPart()))
		}
		col.AppendArr(parts)
		return nil
	}
}

func decimalDecimal32AppendRowFn(scale int) func(col proto.ColumnOf[proto.Decimal32], value decimal.Decimal) error {
	return func(col proto.ColumnOf[proto.Decimal32], value decimal.Decimal) error {
		var part uint32
		part = uint32(decimal.NewFromBigInt(value.Coefficient(), value.Exponent()+int32(scale)).IntPart())
		col.Append(proto.Decimal32(part))
		return nil
	}
}

func decimalDecimal64AppendFn(scale int) func(col proto.ColumnOf[proto.Decimal64], values ...decimal.Decimal) error {
	return func(col proto.ColumnOf[proto.Decimal64], values ...decimal.Decimal) error {
		parts := make([]proto.Decimal64, len(values))
		for i, v := range values {
			parts[i] = proto.Decimal64(uint64(decimal.NewFromBigInt(v.Coefficient(), v.Exponent()+int32(scale)).IntPart()))
		}
		col.AppendArr(parts)
		return nil
	}
}

func decimalDecimal64AppendRowFn(scale int) func(col proto.ColumnOf[proto.Decimal64], value decimal.Decimal) error {
	return func(col proto.ColumnOf[proto.Decimal64], value decimal.Decimal) error {
		var part uint64
		part = uint64(decimal.NewFromBigInt(value.Coefficient(), value.Exponent()+int32(scale)).IntPart())
		col.Append(proto.Decimal64(part))
		return nil
	}
}

func decimalDecimal128AppendFn(scale int) func(col proto.ColumnOf[proto.Decimal128], values ...decimal.Decimal) error {
	return func(col proto.ColumnOf[proto.Decimal128], values ...decimal.Decimal) error {
		parts := make([]proto.Decimal128, len(values))
		for i, v := range values {
			var bi *big.Int
			bi = decimal.NewFromBigInt(v.Coefficient(), v.Exponent()+int32(scale)).BigInt()
			dest := make([]byte, 16)
			bigIntToRaw(dest, bi)
			parts[i] = proto.Decimal128{
				Low:  binary.LittleEndian.Uint64(dest[0 : 64/8]),
				High: binary.LittleEndian.Uint64(dest[64/8 : 128/8]),
			}
		}
		col.AppendArr(parts)
		return nil
	}
}

func decimalDecimal128AppendRowFn(scale int) func(col proto.ColumnOf[proto.Decimal128], value decimal.Decimal) error {
	return func(col proto.ColumnOf[proto.Decimal128], value decimal.Decimal) error {
		var bi *big.Int
		bi = decimal.NewFromBigInt(value.Coefficient(), value.Exponent()+int32(scale)).BigInt()
		dest := make([]byte, 16)
		bigIntToRaw(dest, bi)
		col.Append(proto.Decimal128{
			Low:  binary.LittleEndian.Uint64(dest[0 : 64/8]),
			High: binary.LittleEndian.Uint64(dest[64/8 : 128/8]),
		})
		return nil
	}
}

func decimalDecimal256AppendFn(scale int) func(col proto.ColumnOf[proto.Decimal256], values ...decimal.Decimal) error {
	return func(col proto.ColumnOf[proto.Decimal256], values ...decimal.Decimal) error {
		parts := make([]proto.Decimal256, len(values))
		for i, v := range values {
			var bi *big.Int
			bi = decimal.NewFromBigInt(v.Coefficient(), v.Exponent()+int32(scale)).BigInt()
			dest := make([]byte, 32)
			bigIntToRaw(dest, bi)
			parts[i] = proto.Decimal256{
				Low: proto.UInt128{
					Low:  binary.LittleEndian.Uint64(dest[0 : 64/8]),
					High: binary.LittleEndian.Uint64(dest[64/8 : 128/8]),
				},
				High: proto.UInt128{
					Low:  binary.LittleEndian.Uint64(dest[128/8 : 192/8]),
					High: binary.LittleEndian.Uint64(dest[192/8 : 256/8]),
				},
			}
		}
		col.AppendArr(parts)
		return nil
	}
}

func decimalDecimal256AppendRowFn(scale int) func(col proto.ColumnOf[proto.Decimal256], value decimal.Decimal) error {
	return func(col proto.ColumnOf[proto.Decimal256], value decimal.Decimal) error {
		var bi *big.Int
		bi = decimal.NewFromBigInt(value.Coefficient(), value.Exponent()+int32(scale)).BigInt()
		dest := make([]byte, 32)
		bigIntToRaw(dest, bi)
		col.Append(proto.Decimal256{
			Low: proto.UInt128{
				Low:  binary.LittleEndian.Uint64(dest[0 : 64/8]),
				High: binary.LittleEndian.Uint64(dest[64/8 : 128/8]),
			},
			High: proto.UInt128{
				Low:  binary.LittleEndian.Uint64(dest[128/8 : 192/8]),
				High: binary.LittleEndian.Uint64(dest[192/8 : 256/8]),
			},
		})
		return nil
	}
}

func decimalStringAppendFn[T proto.Decimal32 | proto.Decimal64 | proto.Decimal128 | proto.Decimal256](appendFn func(col proto.ColumnOf[T], values ...decimal.Decimal) error) func(col proto.ColumnOf[T], values ...string) error {
	return func(col proto.ColumnOf[T], values ...string) error {
		decimals := make([]decimal.Decimal, len(values))
		for i := range values {
			d, err := decimal.NewFromString(values[i])
			if err != nil {
				return fmt.Errorf("could not convert \"%v\" to decimal: %w", values[i], err)
			}
			decimals[i] = d
		}
		return appendFn(col, decimals...)
	}
}

func decimalStringAppendRowFn[T proto.Decimal32 | proto.Decimal64 | proto.Decimal128 | proto.Decimal256](appendRowFn func(col proto.ColumnOf[T], value decimal.Decimal) error) func(col proto.ColumnOf[T], value string) error {
	return func(col proto.ColumnOf[T], value string) error {
		d, err := decimal.NewFromString(value)
		if err != nil {
			return fmt.Errorf("could not convert \"%v\" to decimal: %w", value, err)
		}
		return appendRowFn(col, d)
	}
}
