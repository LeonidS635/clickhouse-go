package column

import (
	"database/sql"
	"encoding/json"
	"math/big"
	"net"
	"net/netip"
	"reflect"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
	"github.com/ClickHouse/clickhouse-go/v2/lib/typed-field-column/fields"
	"github.com/google/uuid"
	"github.com/paulmach/orb"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

type appendTarget struct {
	appendValue any
	field       fields.AppendField
}

func (at appendTarget) run(t *testing.T, colType string) {
	sc := &ServerContext{Timezone: time.UTC, VersionMajor: 25, VersionMinor: 6}

	colAny, err := Type(colType).Column("append", sc)
	require.NoError(t, err)
	colTyped, err := Type(colType).Column("typed", sc)
	require.NoError(t, err)

	oldErr := colAny.AppendRow(at.appendValue)
	newErr := colTyped.TypedAppendRow(at.field.Ptr, at.field.TypeID)

	require.True(t, (oldErr == nil) == (newErr == nil), "oldErr: %v != newErr: %v", oldErr, newErr)
	if oldErr != nil {
		return
	}

	finalizeAppendColumn(colAny)
	finalizeAppendColumn(colTyped)

	require.Equal(t, 1, colAny.Rows())
	require.Equal(t, 1, colTyped.Rows())

	left := valueForCompare(colAny.Row(0, false))
	right := valueForCompare(colTyped.Row(0, false))
	require.True(t, reflect.DeepEqual(left, right), "append: %v != typed: %v", left, right)
}

func finalizeAppendColumn(col Interface) {
	switch typed := col.(type) {
	case *LowCardinality:
		typed.Encode(&proto.Buffer{})
	case *Dynamic:
		if len(typed.offsets) == 0 {
			typed.offsets = []int{0}
		}
	case *Variant:
		if len(typed.offsets) == 0 {
			typed.offsets = []int{0}
		}
	}
}

func TestTypedAppendRow(t *testing.T) {
	t.Parallel()

	now := time.Now()
	testUUID := uuid.MustParse("11223344-5566-7788-99aa-bbccddeeff00")
	testIPv4 := net.ParseIP("1.2.3.4")
	testIPv6 := net.ParseIP("2001:db8::1")
	dec := decimal.RequireFromString("12.34")
	bigInt := big.NewInt(123456789)

	cases := []struct {
		colType string
		targets []struct {
			name string
			at   appendTarget
		}
	}{
		{
			colType: "BFloat16",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "float32", at: appendTarget{appendValue: float32(1.5), field: fields.Float32.From(float32(1.5))}},
				{name: "any", at: appendTarget{appendValue: float32(1.5), field: fields.Any.From(any(float32(1.5)))}},
			},
		},
		{
			colType: "Bool",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "bool", at: appendTarget{appendValue: true, field: fields.Bool.From(true)}},
				{name: "sql.NullBool", at: appendTarget{appendValue: sql.NullBool{Bool: true, Valid: true}, field: fields.SQLNullBool.From(sql.NullBool{Bool: true, Valid: true})}},
				{name: "any", at: appendTarget{appendValue: true, field: fields.Any.From(any(true))}},
			},
		},
		{
			colType: "Int8",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "int8", at: appendTarget{appendValue: int8(1), field: fields.Int8.From(int8(1))}},
				{name: "bool", at: appendTarget{appendValue: true, field: fields.Bool.From(true)}},
				{name: "any", at: appendTarget{appendValue: int8(1), field: fields.Any.From(any(int8(1)))}},
			},
		},
		{
			colType: "Int16",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "int16", at: appendTarget{appendValue: int16(2), field: fields.Int16.From(int16(2))}},
				{name: "sql.NullInt16", at: appendTarget{appendValue: sql.NullInt16{Int16: 2, Valid: true}, field: fields.SQLNullInt16.From(sql.NullInt16{Int16: 2, Valid: true})}},
				{name: "any", at: appendTarget{appendValue: int16(2), field: fields.Any.From(any(int16(2)))}},
			},
		},
		{
			colType: "Int32",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "int32", at: appendTarget{appendValue: int32(3), field: fields.Int32.From(int32(3))}},
				{name: "sql.NullInt32", at: appendTarget{appendValue: sql.NullInt32{Int32: 3, Valid: true}, field: fields.SQLNullInt32.From(sql.NullInt32{Int32: 3, Valid: true})}},
				{name: "any", at: appendTarget{appendValue: int32(3), field: fields.Any.From(any(int32(3)))}},
			},
		},
		{
			colType: "Int64",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "int64", at: appendTarget{appendValue: int64(4), field: fields.Int64.From(int64(4))}},
				{name: "sql.NullInt64", at: appendTarget{appendValue: sql.NullInt64{Int64: 4, Valid: true}, field: fields.SQLNullInt64.From(sql.NullInt64{Int64: 4, Valid: true})}},
				{name: "any", at: appendTarget{appendValue: int64(4), field: fields.Any.From(any(int64(4)))}},
			},
		},
		{
			colType: "UInt8",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "uint8", at: appendTarget{appendValue: uint8(5), field: fields.UInt8.From(uint8(5))}},
				{name: "bool", at: appendTarget{appendValue: true, field: fields.Bool.From(true)}},
				{name: "any", at: appendTarget{appendValue: uint8(5), field: fields.Any.From(any(uint8(5)))}},
			},
		},
		{
			colType: "UInt16",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "uint16", at: appendTarget{appendValue: uint16(6), field: fields.UInt16.From(uint16(6))}},
				{name: "any", at: appendTarget{appendValue: uint16(6), field: fields.Any.From(any(uint16(6)))}},
			},
		},
		{
			colType: "UInt32",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "uint32", at: appendTarget{appendValue: uint32(7), field: fields.UInt32.From(uint32(7))}},
				{name: "any", at: appendTarget{appendValue: uint32(7), field: fields.Any.From(any(uint32(7)))}},
			},
		},
		{
			colType: "UInt64",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "uint64", at: appendTarget{appendValue: uint64(8), field: fields.UInt64.From(uint64(8))}},
				{name: "any", at: appendTarget{appendValue: uint64(8), field: fields.Any.From(any(uint64(8)))}},
			},
		},
		{
			colType: "Float32",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "float32", at: appendTarget{appendValue: float32(1.25), field: fields.Float32.From(float32(1.25))}},
				{name: "any", at: appendTarget{appendValue: float32(1.25), field: fields.Any.From(any(float32(1.25)))}},
			},
		},
		{
			colType: "Float64",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "float64", at: appendTarget{appendValue: float64(2.5), field: fields.Float64.From(float64(2.5))}},
				{name: "sql.NullFloat64", at: appendTarget{appendValue: sql.NullFloat64{Float64: 2.5, Valid: true}, field: fields.SQLNullFloat64.From(sql.NullFloat64{Float64: 2.5, Valid: true})}},
				{name: "any", at: appendTarget{appendValue: float64(2.5), field: fields.Any.From(any(float64(2.5)))}},
			},
		},
		{
			colType: "String",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "string", at: appendTarget{appendValue: "hello", field: fields.String.From("hello")}},
				{name: "[]byte", at: appendTarget{appendValue: []byte("hello"), field: fields.SliceByte.From([]byte("hello"))}},
				{name: "json.RawMessage", at: appendTarget{appendValue: json.RawMessage("hello"), field: fields.JSONRawMessage.From(json.RawMessage("hello"))}},
				{name: "sql.NullString", at: appendTarget{appendValue: sql.NullString{String: "hello", Valid: true}, field: fields.SQLNullString.From(sql.NullString{String: "hello", Valid: true})}},
				{name: "any", at: appendTarget{appendValue: "hello", field: fields.Any.From(any("hello"))}},
			},
		},
		{
			colType: "UUID",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "uuid.UUID", at: appendTarget{appendValue: testUUID, field: fields.UUID.From(testUUID)}},
				{name: "string", at: appendTarget{appendValue: testUUID.String(), field: fields.String.From(testUUID.String())}},
				{name: "any", at: appendTarget{appendValue: testUUID, field: fields.Any.From(any(testUUID))}},
			},
		},
		{
			colType: "IPv4",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "net.IP", at: appendTarget{appendValue: testIPv4, field: fields.NetIP.From(testIPv4)}},
				{name: "string", at: appendTarget{appendValue: "1.2.3.4", field: fields.String.From("1.2.3.4")}},
				{name: "netip.Addr", at: appendTarget{appendValue: netip.MustParseAddr("1.2.3.4"), field: fields.NetIPAddr.From(netip.MustParseAddr("1.2.3.4"))}},
				{name: "uint32", at: appendTarget{appendValue: uint32(0x01020304), field: fields.UInt32.From(uint32(0x01020304))}},
				{name: "any", at: appendTarget{appendValue: testIPv4, field: fields.Any.From(any(testIPv4))}},
			},
		},
		{
			colType: "IPv6",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "net.IP", at: appendTarget{appendValue: testIPv6, field: fields.NetIP.From(testIPv6)}},
				{name: "string", at: appendTarget{appendValue: "2001:db8::1", field: fields.String.From("2001:db8::1")}},
				{name: "netip.Addr", at: appendTarget{appendValue: netip.MustParseAddr("2001:db8::1"), field: fields.NetIPAddr.From(netip.MustParseAddr("2001:db8::1"))}},
				{name: "[]byte", at: appendTarget{appendValue: []byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}, field: fields.SliceByte.From([]byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1})}},
				{name: "[16]byte", at: appendTarget{appendValue: [16]byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}, field: fields.Bytes16.From([16]byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1})}},
				{name: "any", at: appendTarget{appendValue: testIPv6, field: fields.Any.From(any(testIPv6))}},
			},
		},
		{
			colType: "Date",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "time.Time", at: appendTarget{appendValue: now, field: fields.Time.From(now)}},
				{name: "string", at: appendTarget{appendValue: now.Format("2006-01-02"), field: fields.String.From(now.Format("2006-01-02"))}},
				{name: "sql.NullTime", at: appendTarget{appendValue: sql.NullTime{Time: now, Valid: true}, field: fields.SQLNullTime.From(sql.NullTime{Time: now, Valid: true})}},
				{name: "any", at: appendTarget{appendValue: now, field: fields.Any.From(any(now))}},
			},
		},
		{
			colType: "Date32",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "time.Time", at: appendTarget{appendValue: now, field: fields.Time.From(now)}},
				{name: "string", at: appendTarget{appendValue: now.Format("2006-01-02"), field: fields.String.From(now.Format("2006-01-02"))}},
				{name: "sql.NullTime", at: appendTarget{appendValue: sql.NullTime{Time: now, Valid: true}, field: fields.SQLNullTime.From(sql.NullTime{Time: now, Valid: true})}},
				{name: "any", at: appendTarget{appendValue: now, field: fields.Any.From(any(now))}},
			},
		},
		{
			colType: "DateTime",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "time.Time", at: appendTarget{appendValue: now, field: fields.Time.From(now)}},
				{name: "int64", at: appendTarget{appendValue: now.Unix(), field: fields.Int64.From(now.Unix())}},
				{name: "string", at: appendTarget{appendValue: now.Format("2006-01-02 15:04:05"), field: fields.String.From(now.Format("2006-01-02 15:04:05"))}},
				{name: "sql.NullTime", at: appendTarget{appendValue: sql.NullTime{Time: now, Valid: true}, field: fields.SQLNullTime.From(sql.NullTime{Time: now, Valid: true})}},
				{name: "any", at: appendTarget{appendValue: now, field: fields.Any.From(any(now))}},
			},
		},
		{
			colType: "DateTime64(3)",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "time.Time", at: appendTarget{appendValue: now, field: fields.Time.From(now)}},
				{name: "int64", at: appendTarget{appendValue: now.UnixMilli(), field: fields.Int64.From(now.UnixMilli())}},
				{name: "string", at: appendTarget{appendValue: now.Format("2006-01-02 15:04:05.000"), field: fields.String.From(now.Format("2006-01-02 15:04:05.000"))}},
				{name: "sql.NullTime", at: appendTarget{appendValue: sql.NullTime{Time: now, Valid: true}, field: fields.SQLNullTime.From(sql.NullTime{Time: now, Valid: true})}},
				{name: "any", at: appendTarget{appendValue: now, field: fields.Any.From(any(now))}},
			},
		},
		{
			colType: "Time",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "duration", at: appendTarget{appendValue: time.Second + 25*time.Millisecond, field: fields.Duration.From(time.Second + 25*time.Millisecond)}},
				{name: "any", at: appendTarget{appendValue: time.Second + 25*time.Millisecond, field: fields.Any.From(any(time.Second + 25*time.Millisecond))}},
			},
		},
		{
			colType: "Time64(3)",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "duration", at: appendTarget{appendValue: time.Second + 25*time.Millisecond, field: fields.Duration.From(time.Second + 25*time.Millisecond)}},
				{name: "any", at: appendTarget{appendValue: time.Second + 25*time.Millisecond, field: fields.Any.From(any(time.Second + 25*time.Millisecond))}},
			},
		},
		{
			colType: "Decimal(9,2)",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "decimal.Decimal", at: appendTarget{appendValue: dec, field: fields.Decimal.From(dec)}},
				{name: "string", at: appendTarget{appendValue: "12.34", field: fields.String.From("12.34")}},
				{name: "any", at: appendTarget{appendValue: dec, field: fields.Any.From(any(dec))}},
			},
		},
		{
			colType: "Int128",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "big.Int", at: appendTarget{appendValue: *bigInt, field: fields.BigInt.From(*bigInt)}},
				{name: "any", at: appendTarget{appendValue: *bigInt, field: fields.Any.From(any(*bigInt))}},
			},
		},
		{
			colType: "UInt128",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "big.Int", at: appendTarget{appendValue: *bigInt, field: fields.BigInt.From(*bigInt)}},
				{name: "any", at: appendTarget{appendValue: *bigInt, field: fields.Any.From(any(*bigInt))}},
			},
		},
		{
			colType: "Int256",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "big.Int", at: appendTarget{appendValue: *bigInt, field: fields.BigInt.From(*bigInt)}},
				{name: "any", at: appendTarget{appendValue: *bigInt, field: fields.Any.From(any(*bigInt))}},
			},
		},
		{
			colType: "UInt256",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "big.Int", at: appendTarget{appendValue: *bigInt, field: fields.BigInt.From(*bigInt)}},
				{name: "any", at: appendTarget{appendValue: *bigInt, field: fields.Any.From(any(*bigInt))}},
			},
		},
		{
			colType: "IntervalSecond",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "string", at: appendTarget{appendValue: "1 Second", field: fields.String.From("1 Second")}},
				{name: "any", at: appendTarget{appendValue: "1 Second", field: fields.Any.From(any("1 Second"))}},
			},
		},
		{
			colType: "Enum8('a'=1,'b'=2)",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "int8", at: appendTarget{appendValue: int8(1), field: fields.Int8.From(int8(1))}},
				{name: "string", at: appendTarget{appendValue: "a", field: fields.String.From("a")}},
				{name: "any", at: appendTarget{appendValue: "a", field: fields.Any.From(any("a"))}},
			},
		},
		{
			colType: "Enum16('x'=1000,'y'=2000)",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "int16", at: appendTarget{appendValue: int16(1000), field: fields.Int16.From(int16(1000))}},
				{name: "string", at: appendTarget{appendValue: "x", field: fields.String.From("x")}},
				{name: "any", at: appendTarget{appendValue: "x", field: fields.Any.From(any("x"))}},
			},
		},
		{
			colType: "FixedString(4)",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "[]byte", at: appendTarget{appendValue: []byte("test"), field: fields.SliceByte.From([]byte("test"))}},
				{name: "string", at: appendTarget{appendValue: "test", field: fields.String.From("test")}},
				{name: "any", at: appendTarget{appendValue: []byte("test"), field: fields.Any.From(any([]byte("test")))}},
			},
		},
		{
			colType: "Point",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "orb.Point", at: appendTarget{appendValue: orb.Point{1, 2}, field: fields.Point.From(orb.Point{1, 2})}},
				{name: "any", at: appendTarget{appendValue: orb.Point{1, 2}, field: fields.Any.From(any(orb.Point{1, 2}))}},
			},
		},
		{
			colType: "Ring",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "orb.Ring", at: appendTarget{appendValue: orb.Ring{{1, 2}, {3, 4}, {1, 2}}, field: fields.Ring.From(orb.Ring{{1, 2}, {3, 4}, {1, 2}})}},
				{name: "any", at: appendTarget{appendValue: orb.Ring{{1, 2}, {3, 4}, {1, 2}}, field: fields.Any.From(any(orb.Ring{{1, 2}, {3, 4}, {1, 2}}))}},
			},
		},
		{
			colType: "Polygon",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "orb.Polygon", at: appendTarget{appendValue: orb.Polygon{{{1, 2}, {3, 4}, {1, 2}}}, field: fields.Polygon.From(orb.Polygon{{{1, 2}, {3, 4}, {1, 2}}})}},
				{name: "any", at: appendTarget{appendValue: orb.Polygon{{{1, 2}, {3, 4}, {1, 2}}}, field: fields.Any.From(any(orb.Polygon{{{1, 2}, {3, 4}, {1, 2}}}))}},
			},
		},
		{
			colType: "MultiPolygon",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "orb.MultiPolygon", at: appendTarget{appendValue: orb.MultiPolygon{{{{1, 2}, {3, 4}, {1, 2}}}}, field: fields.MultiPolygon.From(orb.MultiPolygon{{{{1, 2}, {3, 4}, {1, 2}}}})}},
				{name: "any", at: appendTarget{appendValue: orb.MultiPolygon{{{{1, 2}, {3, 4}, {1, 2}}}}, field: fields.Any.From(any(orb.MultiPolygon{{{{1, 2}, {3, 4}, {1, 2}}}}))}},
			},
		},
		{
			colType: "LineString",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "orb.LineString", at: appendTarget{appendValue: orb.LineString{{1, 2}, {3, 4}}, field: fields.LineString.From(orb.LineString{{1, 2}, {3, 4}})}},
				{name: "any", at: appendTarget{appendValue: orb.LineString{{1, 2}, {3, 4}}, field: fields.Any.From(any(orb.LineString{{1, 2}, {3, 4}}))}},
			},
		},
		{
			colType: "MultiLineString",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "orb.MultiLineString", at: appendTarget{appendValue: orb.MultiLineString{{{1, 2}, {3, 4}}}, field: fields.MultiLineString.From(orb.MultiLineString{{{1, 2}, {3, 4}}})}},
				{name: "any", at: appendTarget{appendValue: orb.MultiLineString{{{1, 2}, {3, 4}}}, field: fields.Any.From(any(orb.MultiLineString{{{1, 2}, {3, 4}}}))}},
			},
		},
		{
			colType: "QBit(Float32, 3)",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "[]float32", at: appendTarget{appendValue: []float32{0.1, 0.2, 0.3}, field: fields.SliceFloat32.From([]float32{0.1, 0.2, 0.3})}},
				{name: "[]float64", at: appendTarget{appendValue: []float64{0.1, 0.2, 0.3}, field: fields.SliceFloat64.From([]float64{0.1, 0.2, 0.3})}},
				{name: "any", at: appendTarget{appendValue: []float32{0.1, 0.2, 0.3}, field: fields.Any.From(any([]float32{0.1, 0.2, 0.3}))}}},
		},
		{
			colType: "Nullable(Int8)",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "int8", at: appendTarget{appendValue: int8(1), field: fields.Int8.From(int8(1))}},
				{name: "nil", at: appendTarget{appendValue: nil, field: fields.Any.From(any(nil))}},
				{name: "any", at: appendTarget{appendValue: int8(1), field: fields.Any.From(any(int8(1)))}},
			},
		},
		{
			colType: "LowCardinality(String)",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "string via any", at: appendTarget{appendValue: "low", field: fields.Any.From(any("low"))}},
				{name: "string", at: appendTarget{appendValue: "low", field: fields.String.From("low")}},
			},
		},
		{
			colType: "Array(Int32)",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "[]int32", at: appendTarget{appendValue: []int32{1, 2, 3}, field: fields.SliceInt32.From([]int32{1, 2, 3})}},
				{name: "any", at: appendTarget{appendValue: []int32{1, 2, 3}, field: fields.Any.From([]int32{1, 2, 3})}},
			},
		},
		{
			colType: "Map(String, Int32)",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "map", at: appendTarget{appendValue: map[string]int32{"a": 1, "b": 2}, field: fields.Any.From(any(map[string]int32{"a": 1, "b": 2}))}},
			},
		},
		{
			colType: "Tuple(String, Int64)",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "slice", at: appendTarget{appendValue: []any{"hello", int64(42)}, field: fields.Any.From(any([]any{"hello", int64(42)}))}},
			},
		},
		{
			colType: "Dynamic",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "dynamic", at: appendTarget{appendValue: chcol.NewDynamicWithType("dyn", "String"), field: fields.Dynamic.From(chcol.NewDynamicWithType("dyn", "String"))}},
				{name: "any", at: appendTarget{appendValue: chcol.NewDynamicWithType("dyn", "String"), field: fields.Any.From(any(chcol.NewDynamicWithType("dyn", "String")))}},
			},
		},
		{
			colType: "Variant(String)",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "variant", at: appendTarget{appendValue: chcol.NewVariantWithType("variant", "String"), field: fields.Variant.From(chcol.NewVariantWithType("variant", "String"))}},
				{name: "any", at: appendTarget{appendValue: chcol.NewVariantWithType("variant", "String"), field: fields.Any.From(any(chcol.NewVariantWithType("variant", "String")))}},
			},
		},
		{
			colType: "JSON",
			targets: []struct {
				name string
				at   appendTarget
			}{
				{name: "string", at: appendTarget{appendValue: "{\"a\":1}", field: fields.Any.From(any("{\"a\":1}"))}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.colType, func(t *testing.T) {
			t.Parallel()
			for _, target := range tc.targets {
				t.Run(target.name, func(t *testing.T) {
					t.Parallel()
					target.at.run(t, tc.colType)
				})
			}
		})
	}
}
