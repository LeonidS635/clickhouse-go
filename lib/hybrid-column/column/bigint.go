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
	return &bigIntColumnWrapper[proto.Int128]{
		TypedColumn: TypedColumn[big.Int, proto.Int128]{
			name:   name,
			chType: t,
			col:    &proto.ColInt128{},
			scanHooks: []hooks.ScanHook[proto.Int128]{
				hooks.DefaultScanHook[big.Int](bigIntProtoInt128RowFn),
			},
			appendHooks: []hooks.AppendHook[proto.Int128]{
				hooks.DefaultAppendHook[big.Int](bigIntProtoInt128AppendFn),
			},
			appendRowHooks: []hooks.AppendRowHook[proto.Int128]{
				hooks.DefaultAppendRowHook[big.Int](bigIntProtoInt128AppendRowFn),
			},
			// typed
			typedScanHooks: []hooks.TypedScanHook[proto.Int128]{
				hooks.DefaultTypedScanHook[big.Int](types.FieldTypeIDBigInt, bigIntProtoInt128RowFn),
			},
			typedAppendRowHooks: []hooks.TypedAppendRowHook[proto.Int128]{
				hooks.DefaultTypedAppendRowHook[big.Int](types.FieldTypeIDBigInt, bigIntProtoInt128AppendRowFn),
			},
		},
	}, nil
}

func initInt256Column(name string, t Type) (*Int256, error) {
	return &bigIntColumnWrapper[proto.Int256]{
		TypedColumn: TypedColumn[big.Int, proto.Int256]{
			name:   name,
			chType: t,
			col:    &proto.ColInt256{},
			scanHooks: []hooks.ScanHook[proto.Int256]{
				hooks.DefaultScanHook[big.Int](bigIntProtoInt256RowFn),
			},
			appendHooks: []hooks.AppendHook[proto.Int256]{
				hooks.DefaultAppendHook[big.Int](bigIntProtoInt256AppendFn),
			},
			appendRowHooks: []hooks.AppendRowHook[proto.Int256]{
				hooks.DefaultAppendRowHook[big.Int](bigIntProtoInt256AppendRowFn),
			},
			// typed
			typedScanHooks: []hooks.TypedScanHook[proto.Int256]{
				hooks.DefaultTypedScanHook[big.Int](types.FieldTypeIDBigInt, bigIntProtoInt256RowFn),
			},
			typedAppendRowHooks: []hooks.TypedAppendRowHook[proto.Int256]{
				hooks.DefaultTypedAppendRowHook[big.Int](types.FieldTypeIDBigInt, bigIntProtoInt256AppendRowFn),
			},
		},
	}, nil
}

func initUInt128Column(name string, t Type) (*UInt128, error) {
	return &bigIntColumnWrapper[proto.UInt128]{
		TypedColumn: TypedColumn[big.Int, proto.UInt128]{
			name:   name,
			chType: t,
			col:    &proto.ColUInt128{},
			scanHooks: []hooks.ScanHook[proto.UInt128]{
				hooks.DefaultScanHook[big.Int](bigIntProtoUInt128RowFn),
			},
			appendHooks: []hooks.AppendHook[proto.UInt128]{
				hooks.DefaultAppendHook[big.Int](bigIntProtoUInt128AppendFn),
			},
			appendRowHooks: []hooks.AppendRowHook[proto.UInt128]{
				hooks.DefaultAppendRowHook[big.Int](bigIntProtoUInt128AppendRowFn),
			},
			// typed
			typedScanHooks: []hooks.TypedScanHook[proto.UInt128]{
				hooks.DefaultTypedScanHook[big.Int](types.FieldTypeIDBigInt, bigIntProtoUInt128RowFn),
			},
			typedAppendRowHooks: []hooks.TypedAppendRowHook[proto.UInt128]{
				hooks.DefaultTypedAppendRowHook[big.Int](types.FieldTypeIDBigInt, bigIntProtoUInt128AppendRowFn),
			},
		},
	}, nil
}

func initUInt256Column(name string, t Type) (*UInt256, error) {
	return &bigIntColumnWrapper[proto.UInt256]{
		TypedColumn: TypedColumn[big.Int, proto.UInt256]{
			name:   name,
			chType: t,
			col:    &proto.ColUInt256{},
			scanHooks: []hooks.ScanHook[proto.UInt256]{
				hooks.DefaultScanHook[big.Int](bigIntProtoUInt256RowFn),
			},
			appendHooks: []hooks.AppendHook[proto.UInt256]{
				hooks.DefaultAppendHook[big.Int](bigIntProtoUInt256AppendFn),
			},
			appendRowHooks: []hooks.AppendRowHook[proto.UInt256]{
				hooks.DefaultAppendRowHook[big.Int](bigIntProtoUInt256AppendRowFn),
			},
			// typed
			typedScanHooks: []hooks.TypedScanHook[proto.UInt256]{
				hooks.DefaultTypedScanHook[big.Int](types.FieldTypeIDBigInt, bigIntProtoUInt256RowFn),
			},
			typedAppendRowHooks: []hooks.TypedAppendRowHook[proto.UInt256]{
				hooks.DefaultTypedAppendRowHook[big.Int](types.FieldTypeIDBigInt, bigIntProtoUInt256AppendRowFn),
			},
		},
	}, nil
}

// ==== BigInt column wrapper =========

type bigIntColumnWrapper[T proto.Int128 | proto.UInt128 | proto.Int256 | proto.UInt256] struct {
	TypedColumn[big.Int, T]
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

func bigIntProtoInt128AppendRowFn(col proto.ColumnOf[proto.Int128], value big.Int) error {
	dest := make([]byte, 16)
	bigIntToRaw(dest, new(big.Int).Set(&value))
	col.Append(proto.Int128{
		Low:  binary.LittleEndian.Uint64(dest[0 : 64/8]),
		High: binary.LittleEndian.Uint64(dest[64/8 : 128/8]),
	})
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

func bigIntProtoUInt128AppendRowFn(col proto.ColumnOf[proto.UInt128], value big.Int) error {
	dest := make([]byte, 16)
	bigIntToRaw(dest, new(big.Int).Set(&value))
	col.Append(proto.UInt128{
		Low:  binary.LittleEndian.Uint64(dest[0 : 64/8]),
		High: binary.LittleEndian.Uint64(dest[64/8 : 128/8]),
	})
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

func bigIntProtoInt256AppendRowFn(col proto.ColumnOf[proto.Int256], value big.Int) error {
	dest := make([]byte, 32)
	bigIntToRaw(dest, new(big.Int).Set(&value))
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

func bigIntProtoUInt256AppendRowFn(col proto.ColumnOf[proto.UInt256], value big.Int) error {
	dest := make([]byte, 32)
	bigIntToRaw(dest, new(big.Int).Set(&value))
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
	return nil
}
