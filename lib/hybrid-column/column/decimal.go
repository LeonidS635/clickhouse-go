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

type Decimal struct {
	scale     int
	precision int

	Interface
}

func (c *Decimal) Scale() int64 {
	return int64(c.scale)
}

func (c *Decimal) Precision() int64 {
	return int64(c.precision)
}

// ============================================================================

func initDecimalColumn(name string, t Type) (*Decimal, error) {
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

	var col Interface
	switch {
	case precision <= 9:
		col = &Column[decimal.Decimal, proto.Decimal32]{name: name, type_: t, typedColumn: getDecimal32TypedColumn(scale)}
	case precision <= 18:
		col = &Column[decimal.Decimal, proto.Decimal64]{name: name, type_: t, typedColumn: getDecimal64TypedColumn(scale)}
	case precision <= 38:
		col = &Column[decimal.Decimal, proto.Decimal128]{name: name, type_: t, typedColumn: getDecimal128TypedColumn(scale)}
	default:
		col = &Column[decimal.Decimal, proto.Decimal256]{name: name, type_: t, typedColumn: getDecimal256TypedColumn(scale)}
	}
	return &Decimal{scale: scale, precision: precision, Interface: col}, nil
}

// Decimal32
func getDecimal32TypedColumn(scale int) typedColumn[decimal.Decimal, proto.Decimal32] {
	return typedColumn[decimal.Decimal, proto.Decimal32]{
		col: &proto.ColDecimal32{},
		hooks: []hooks.Hook[proto.Decimal32]{
			hooks.DefaultHook(types.FieldTypeIDDecimal, decimalDecimal32RowFn(scale), decimalDecimal32AppendFn(scale)),
			hooks.DefaultHook(types.FieldTypeIDString, nil, decimalStringAppendFn(decimalDecimal32AppendFn(scale))),
		},
		rowFn: decimalDecimal32RowFn(scale),
	}
}

// Decimal64
func getDecimal64TypedColumn(scale int) typedColumn[decimal.Decimal, proto.Decimal64] {
	return typedColumn[decimal.Decimal, proto.Decimal64]{
		col: &proto.ColDecimal64{},
		hooks: []hooks.Hook[proto.Decimal64]{
			hooks.DefaultHook(types.FieldTypeIDDecimal, decimalDecimal64RowFn(scale), decimalDecimal64AppendFn(scale)),
			hooks.DefaultHook(types.FieldTypeIDString, nil, decimalStringAppendFn(decimalDecimal64AppendFn(scale))),
		},
		rowFn: decimalDecimal64RowFn(scale),
	}
}

// Decimal128
func getDecimal128TypedColumn(scale int) typedColumn[decimal.Decimal, proto.Decimal128] {
	return typedColumn[decimal.Decimal, proto.Decimal128]{
		col: &proto.ColDecimal128{},
		hooks: []hooks.Hook[proto.Decimal128]{
			hooks.DefaultHook(types.FieldTypeIDDecimal, decimalDecimal128RowFn(scale), decimalDecimal128AppendFn(scale)),
			hooks.DefaultHook(types.FieldTypeIDString, nil, decimalStringAppendFn(decimalDecimal128AppendFn(scale))),
		},
		rowFn: decimalDecimal128RowFn(scale),
	}
}

// Decimal256
func getDecimal256TypedColumn(scale int) typedColumn[decimal.Decimal, proto.Decimal256] {
	return typedColumn[decimal.Decimal, proto.Decimal256]{
		col: &proto.ColDecimal256{},
		hooks: []hooks.Hook[proto.Decimal256]{
			hooks.DefaultHook(types.FieldTypeIDDecimal, decimalDecimal256RowFn(scale), decimalDecimal256AppendFn(scale)),
			hooks.DefaultHook(types.FieldTypeIDString, nil, decimalStringAppendFn(decimalDecimal256AppendFn(scale))),
		},
		rowFn: decimalDecimal256RowFn(scale),
	}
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
		for _, v := range values {
			var part uint32
			part = uint32(decimal.NewFromBigInt(v.Coefficient(), v.Exponent()+int32(scale)).IntPart())
			col.Append(proto.Decimal32(part))
		}
		return nil
	}
}

func decimalDecimal64AppendFn(scale int) func(col proto.ColumnOf[proto.Decimal64], values ...decimal.Decimal) error {
	return func(col proto.ColumnOf[proto.Decimal64], values ...decimal.Decimal) error {
		for _, v := range values {
			var part uint64
			part = uint64(decimal.NewFromBigInt(v.Coefficient(), v.Exponent()+int32(scale)).IntPart())
			col.Append(proto.Decimal64(part))
		}
		return nil
	}
}

func decimalDecimal128AppendFn(scale int) func(col proto.ColumnOf[proto.Decimal128], values ...decimal.Decimal) error {
	return func(col proto.ColumnOf[proto.Decimal128], values ...decimal.Decimal) error {
		for _, v := range values {
			var bi *big.Int
			bi = decimal.NewFromBigInt(v.Coefficient(), v.Exponent()+int32(scale)).BigInt()
			dest := make([]byte, 16)
			bigIntToRaw(dest, bi)
			col.Append(proto.Decimal128{
				Low:  binary.LittleEndian.Uint64(dest[0 : 64/8]),
				High: binary.LittleEndian.Uint64(dest[64/8 : 128/8]),
			})
		}
		return nil
	}
}

func decimalDecimal256AppendFn(scale int) func(col proto.ColumnOf[proto.Decimal256], values ...decimal.Decimal) error {
	return func(col proto.ColumnOf[proto.Decimal256], values ...decimal.Decimal) error {
		for _, v := range values {
			var bi *big.Int
			bi = decimal.NewFromBigInt(v.Coefficient(), v.Exponent()+int32(scale)).BigInt()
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
		}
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
