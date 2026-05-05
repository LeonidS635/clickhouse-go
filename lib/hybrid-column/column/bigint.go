package column

import (
	"encoding/binary"
	"math/big"
	"reflect"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type (
	Int128  = bigIntColumnWrapper[proto.Int128]
	Int256  = bigIntColumnWrapper[proto.Int256]
	UInt128 = bigIntColumnWrapper[proto.UInt128]
	UInt256 = bigIntColumnWrapper[proto.UInt256]
)

func initInt128Column(name string, t Type) (*Int128, error) {
	typedCol := getInt128TypedColumn()
	return &bigIntColumnWrapper[proto.Int128]{Column: Column[big.Int, proto.Int128]{name: name, type_: t, typedColumn: typedCol}}, nil
}

func initInt256Column(name string, t Type) (*Int256, error) {
	typedCol := getInt256TypedColumn()
	return &bigIntColumnWrapper[proto.Int256]{Column: Column[big.Int, proto.Int256]{name: name, type_: t, typedColumn: typedCol}}, nil
}

func initUInt128Column(name string, t Type) (*UInt128, error) {
	typedCol := getUInt128TypedColumn()
	return &bigIntColumnWrapper[proto.UInt128]{Column: Column[big.Int, proto.UInt128]{name: name, type_: t, typedColumn: typedCol}}, nil
}

func initUInt256Column(name string, t Type) (*UInt256, error) {
	typedCol := getUInt256TypedColumn()
	return &bigIntColumnWrapper[proto.UInt256]{Column: Column[big.Int, proto.UInt256]{name: name, type_: t, typedColumn: typedCol}}, nil
}

// Int128
func getInt128TypedColumn() typedColumn[big.Int, proto.Int128] {
	return typedColumn[big.Int, proto.Int128]{
		col: &proto.ColInt128{},
		hooks: []hooks.Hook[proto.Int128]{
			hooks.DefaultHook(types.FieldTypeIDBigInt, bigIntProtoInt128RowFn, bigIntProtoInt128AppendFn),
		},
		rowFn: bigIntProtoInt128RowFn,
	}
}

// Int256
func getInt256TypedColumn() typedColumn[big.Int, proto.Int256] {
	return typedColumn[big.Int, proto.Int256]{
		col: &proto.ColInt256{},
		hooks: []hooks.Hook[proto.Int256]{
			hooks.DefaultHook(types.FieldTypeIDBigInt, bigIntProtoInt256RowFn, bigIntProtoInt256AppendFn),
		},
		rowFn: bigIntProtoInt256RowFn,
	}
}

// UInt128
func getUInt128TypedColumn() typedColumn[big.Int, proto.UInt128] {
	return typedColumn[big.Int, proto.UInt128]{
		col: &proto.ColUInt128{},
		hooks: []hooks.Hook[proto.UInt128]{
			hooks.DefaultHook(types.FieldTypeIDBigInt, bigIntProtoUInt128RowFn, bigIntProtoUInt128AppendFn),
		},
		rowFn: bigIntProtoUInt128RowFn,
	}
}

// UInt256
func getUInt256TypedColumn() typedColumn[big.Int, proto.UInt256] {
	return typedColumn[big.Int, proto.UInt256]{
		col: &proto.ColUInt256{},
		hooks: []hooks.Hook[proto.UInt256]{
			hooks.DefaultHook(types.FieldTypeIDBigInt, bigIntProtoUInt256RowFn, bigIntProtoUInt256AppendFn),
		},
		rowFn: bigIntProtoUInt256RowFn,
	}
}

// ==== BigInt column wrapper =========

type bigIntColumnWrapper[T proto.Int128 | proto.UInt128 | proto.Int256 | proto.UInt256] struct {
	Column[big.Int, T]
}

// We need a custom ScanType method because for BigInt columns it should return reflect.TypeFor[*big.Int])(),
// while the generic implementation will return reflect.TypeFor[big.Int])().
func (*bigIntColumnWrapper[T]) ScanType() reflect.Type {
	return scanTypeBigInt
}

// ==== BigInt row fn =================

func endianSwap(src []byte, not bool) {
	for i := 0; i < len(src)/2; i++ {
		if not {
			src[i], src[len(src)-i-1] = ^src[len(src)-i-1], ^src[i]
		} else {
			src[i], src[len(src)-i-1] = src[len(src)-i-1], src[i]
		}
	}
}

func rawToBigInt(v []byte, signed bool) big.Int {
	// LittleEndian to BigEndian
	endianSwap(v, false)
	var lt = new(big.Int)
	if signed && len(v) > 0 && v[0]&0x80 != 0 {
		// [0] ^ will +1
		for i := 0; i < len(v); i++ {
			v[i] = ^v[i]
		}
		lt.SetBytes(v)
		// neg ^ will -1
		lt.Not(lt)
	} else {
		lt.SetBytes(v)
	}
	return *lt
}

func bigIntProtoInt128RowFn(col proto.ColumnOf[proto.Int128], i int) big.Int {
	b := make([]byte, 16)
	v := col.Row(i)
	binary.LittleEndian.PutUint64(b[0:64/8], v.Low)
	binary.LittleEndian.PutUint64(b[64/8:128/8], v.High)
	return rawToBigInt(b, true)
}

func bigIntProtoUInt128RowFn(col proto.ColumnOf[proto.UInt128], i int) big.Int {
	b := make([]byte, 16)
	v := col.Row(i)
	binary.LittleEndian.PutUint64(b[0:64/8], v.Low)
	binary.LittleEndian.PutUint64(b[64/8:128/8], v.High)
	return rawToBigInt(b, false)
}

func bigIntProtoInt256RowFn(col proto.ColumnOf[proto.Int256], i int) big.Int {
	b := make([]byte, 32)
	v := col.Row(i)
	binary.LittleEndian.PutUint64(b[0:64/8], v.Low.Low)
	binary.LittleEndian.PutUint64(b[64/8:128/8], v.Low.High)
	binary.LittleEndian.PutUint64(b[128/8:192/8], v.High.Low)
	binary.LittleEndian.PutUint64(b[192/8:256/8], v.High.High)
	return rawToBigInt(b, true)
}

func bigIntProtoUInt256RowFn(col proto.ColumnOf[proto.UInt256], i int) big.Int {
	b := make([]byte, 32)
	v := col.Row(i)
	binary.LittleEndian.PutUint64(b[0:64/8], v.Low.Low)
	binary.LittleEndian.PutUint64(b[64/8:128/8], v.Low.High)
	binary.LittleEndian.PutUint64(b[128/8:192/8], v.High.Low)
	binary.LittleEndian.PutUint64(b[192/8:256/8], v.High.High)
	return rawToBigInt(b, false)
}

// ==== BigInt append fn ==============

func bigIntToRaw(dest []byte, v *big.Int) {
	var sign int
	if v.Sign() < 0 {
		v.Not(v).FillBytes(dest)
		sign = -1
	} else {
		v.FillBytes(dest)
	}
	endianSwap(dest, sign < 0)
}

func bigIntProtoInt128AppendFn(col proto.ColumnOf[proto.Int128], values ...big.Int) error {
	dest := make([]byte, 16)
	for i := range values {
		bigIntToRaw(dest, new(big.Int).Set(&values[i]))
		col.Append(proto.Int128{
			Low:  binary.LittleEndian.Uint64(dest[0 : 64/8]),
			High: binary.LittleEndian.Uint64(dest[64/8 : 128/8]),
		})
	}
	return nil
}

func bigIntProtoUInt128AppendFn(col proto.ColumnOf[proto.UInt128], values ...big.Int) error {
	dest := make([]byte, 16)
	for i := range values {
		bigIntToRaw(dest, new(big.Int).Set(&values[i]))
		col.Append(proto.UInt128{
			Low:  binary.LittleEndian.Uint64(dest[0 : 64/8]),
			High: binary.LittleEndian.Uint64(dest[64/8 : 128/8]),
		})
	}
	return nil
}

func bigIntProtoInt256AppendFn(col proto.ColumnOf[proto.Int256], values ...big.Int) error {
	dest := make([]byte, 32)
	for i := range values {
		bigIntToRaw(dest, new(big.Int).Set(&values[i]))
		col.Append(proto.Int256{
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

func bigIntProtoUInt256AppendFn(col proto.ColumnOf[proto.UInt256], values ...big.Int) error {
	dest := make([]byte, 32)
	for i := range values {
		bigIntToRaw(dest, new(big.Int).Set(&values[i]))
		col.Append(proto.UInt256{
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
