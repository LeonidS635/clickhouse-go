package column

import (
	"database/sql"
	"encoding"
	"encoding/json"
	"math/big"
	"net"
	"net/netip"
	"reflect"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/fields"
	"github.com/google/uuid"
	"github.com/paulmach/orb"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

type scanTarget[T any] struct {
	dest  any
	field fields.ScanField
}

func (st scanTarget[T]) run(t *testing.T, col Interface) {
	oldScanErr := col.ScanRow(st.dest, 0)
	newScanErr := col.TypedScanRow(st.field.Ptr, st.field.TypeID, 0)

	require.True(t, (oldScanErr == nil) == (newScanErr == nil), "oldScanErr: %v != newScanErr: %v", oldScanErr, newScanErr)
	if oldScanErr != nil {
		return
	}

	destVal := valueForCompare(st.dest)
	fieldVal := valueForCompare((*T)(st.field.Ptr))
	require.True(t, reflect.DeepEqual(destVal, fieldVal), "dest: %v != field: %v", destVal, fieldVal)
}

type interfaceScanTarget interface {
	run(t *testing.T, col Interface)
}

func TestTypedScanRow(t *testing.T) {
	t.Parallel()

	sc := &ServerContext{Timezone: time.UTC, VersionMajor: 25, VersionMinor: 6}

	testCases := []struct {
		colType     string
		argToAppend any
		targets     []struct {
			name string
			st   interfaceScanTarget
		}
	}{
		{
			colType:     "BFloat16",
			argToAppend: float32(1.5),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "float32", st: scanTarget[float32]{dest: new(float32), field: fields.Float32.Into(new(float32))}},
				{name: "float32 ptr", st: scanTarget[float32]{dest: new(*float32), field: fields.Float32.IntoPtr(new(*float32))}},
				{name: "any", st: scanTarget[any]{dest: new(float32), field: fields.Any.Into(new(float32))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullFloat64), field: fields.SQLScanner.Into(new(sql.NullFloat64))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "Bool",
			argToAppend: true,
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "bool", st: scanTarget[bool]{dest: new(bool), field: fields.Bool.Into(new(bool))}},
				{name: "bool ptr", st: scanTarget[bool]{dest: new(*bool), field: fields.Bool.IntoPtr(new(*bool))}},
				{name: "any", st: scanTarget[any]{dest: new(bool), field: fields.Any.Into(new(bool))}},
				{name: "sql.NullBool", st: scanTarget[sql.NullBool]{dest: new(sql.NullBool), field: fields.SQLNullBool.Into(new(sql.NullBool))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullBool), field: fields.SQLScanner.Into(new(sql.NullBool))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "Int8",
			argToAppend: int8(1),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "int8", st: scanTarget[int8]{dest: new(int8), field: fields.Int8.Into(new(int8))}},
				{name: "int8 ptr", st: scanTarget[int8]{dest: new(*int8), field: fields.Int8.IntoPtr(new(*int8))}},
				{name: "bool", st: scanTarget[bool]{dest: new(bool), field: fields.Bool.Into(new(bool))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullInt64), field: fields.SQLScanner.Into(new(sql.NullInt64))}},
				{name: "any", st: scanTarget[any]{dest: new(int8), field: fields.Any.Into(new(int8))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "Int16",
			argToAppend: int16(2),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "int16", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
				{name: "int16 ptr", st: scanTarget[int16]{dest: new(*int16), field: fields.Int16.IntoPtr(new(*int16))}},
				{name: "any", st: scanTarget[any]{dest: new(int16), field: fields.Any.Into(new(int16))}},
				{name: "sql.NullInt16", st: scanTarget[sql.NullInt16]{dest: new(sql.NullInt16), field: fields.SQLNullInt16.Into(new(sql.NullInt16))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullInt16), field: fields.SQLScanner.Into(new(sql.NullInt16))}},
				{name: "incompatible", st: scanTarget[bool]{dest: new(bool), field: fields.Bool.Into(new(bool))}},
			},
		},
		{
			colType:     "Int32",
			argToAppend: int32(3),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "int32", st: scanTarget[int32]{dest: new(int32), field: fields.Int32.Into(new(int32))}},
				{name: "int32 ptr", st: scanTarget[int32]{dest: new(*int32), field: fields.Int32.IntoPtr(new(*int32))}},
				{name: "any", st: scanTarget[any]{dest: new(int32), field: fields.Any.Into(new(int32))}},
				{name: "sql.NullInt32", st: scanTarget[sql.NullInt32]{dest: new(sql.NullInt32), field: fields.SQLNullInt32.Into(new(sql.NullInt32))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullInt32), field: fields.SQLScanner.Into(new(sql.NullInt32))}},
				{name: "incompatible", st: scanTarget[bool]{dest: new(bool), field: fields.Bool.Into(new(bool))}},
			},
		},
		{
			colType:     "Int64",
			argToAppend: int64(4),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "int64", st: scanTarget[int64]{dest: new(int64), field: fields.Int64.Into(new(int64))}},
				{name: "int64 ptr", st: scanTarget[int64]{dest: new(*int64), field: fields.Int64.IntoPtr(new(*int64))}},
				{name: "any", st: scanTarget[any]{dest: new(int64), field: fields.Any.Into(new(int64))}},
				{name: "time.Duration", st: scanTarget[time.Duration]{dest: new(time.Duration), field: fields.Duration.Into(new(time.Duration))}},
				{name: "sql.NullInt64", st: scanTarget[sql.NullInt64]{dest: new(sql.NullInt64), field: fields.SQLNullInt64.Into(new(sql.NullInt64))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullInt64), field: fields.SQLScanner.Into(new(sql.NullInt64))}},
				{name: "incompatible", st: scanTarget[bool]{dest: new(bool), field: fields.Bool.Into(new(bool))}},
			},
		},
		{
			colType:     "UInt8",
			argToAppend: uint8(5),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "uint8", st: scanTarget[uint8]{dest: new(uint8), field: fields.UInt8.Into(new(uint8))}},
				{name: "uint8 ptr", st: scanTarget[uint8]{dest: new(*uint8), field: fields.UInt8.IntoPtr(new(*uint8))}},
				{name: "any", st: scanTarget[any]{dest: new(uint8), field: fields.Any.Into(new(uint8))}},
				{name: "bool", st: scanTarget[bool]{dest: new(bool), field: fields.Bool.Into(new(bool))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullInt16), field: fields.SQLScanner.Into(new(sql.NullInt16))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "UInt16",
			argToAppend: uint16(6),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "uint16", st: scanTarget[uint16]{dest: new(uint16), field: fields.UInt16.Into(new(uint16))}},
				{name: "uint16 ptr", st: scanTarget[uint16]{dest: new(*uint16), field: fields.UInt16.IntoPtr(new(*uint16))}},
				{name: "any", st: scanTarget[any]{dest: new(uint16), field: fields.Any.Into(new(uint16))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullInt64), field: fields.SQLScanner.Into(new(sql.NullInt64))}},
				{name: "incompatible", st: scanTarget[bool]{dest: new(bool), field: fields.Bool.Into(new(bool))}},
			},
		},
		{
			colType:     "UInt32",
			argToAppend: uint32(7),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "uint32", st: scanTarget[uint32]{dest: new(uint32), field: fields.UInt32.Into(new(uint32))}},
				{name: "uint32 ptr", st: scanTarget[uint32]{dest: new(*uint32), field: fields.UInt32.IntoPtr(new(*uint32))}},
				{name: "any", st: scanTarget[any]{dest: new(uint32), field: fields.Any.Into(new(uint32))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullInt64), field: fields.SQLScanner.Into(new(sql.NullInt64))}},
				{name: "incompatible", st: scanTarget[bool]{dest: new(bool), field: fields.Bool.Into(new(bool))}},
			},
		},
		{
			colType:     "UInt64",
			argToAppend: uint64(8),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "uint64", st: scanTarget[uint64]{dest: new(uint64), field: fields.UInt64.Into(new(uint64))}},
				{name: "uint64 ptr", st: scanTarget[uint64]{dest: new(*uint64), field: fields.UInt64.IntoPtr(new(*uint64))}},
				{name: "any", st: scanTarget[any]{dest: new(uint64), field: fields.Any.Into(new(uint64))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullInt64), field: fields.SQLScanner.Into(new(sql.NullInt64))}},
				{name: "incompatible", st: scanTarget[bool]{dest: new(bool), field: fields.Bool.Into(new(bool))}},
			},
		},
		{
			colType:     "Float32",
			argToAppend: float32(1.25),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "float32", st: scanTarget[float32]{dest: new(float32), field: fields.Float32.Into(new(float32))}},
				{name: "float32 ptr", st: scanTarget[float32]{dest: new(*float32), field: fields.Float32.IntoPtr(new(*float32))}},
				{name: "any", st: scanTarget[any]{dest: new(float32), field: fields.Any.Into(new(float32))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullFloat64), field: fields.SQLScanner.Into(new(sql.NullFloat64))}},
				{name: "incompatible", st: scanTarget[bool]{dest: new(bool), field: fields.Bool.Into(new(bool))}},
			},
		},
		{
			colType:     "Float64",
			argToAppend: float64(2.5),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "float64", st: scanTarget[float64]{dest: new(float64), field: fields.Float64.Into(new(float64))}},
				{name: "float64 ptr", st: scanTarget[float64]{dest: new(*float64), field: fields.Float64.IntoPtr(new(*float64))}},
				{name: "any", st: scanTarget[any]{dest: new(float64), field: fields.Any.Into(new(float64))}},
				{name: "sql.NullFloat64", st: scanTarget[sql.NullFloat64]{dest: new(sql.NullFloat64), field: fields.SQLNullFloat64.Into(new(sql.NullFloat64))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullFloat64), field: fields.SQLScanner.Into(new(sql.NullFloat64))}},
				{name: "incompatible", st: scanTarget[bool]{dest: new(bool), field: fields.Bool.Into(new(bool))}},
			},
		},
		{
			colType:     "String",
			argToAppend: "hello",
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "string", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
				{name: "string ptr", st: scanTarget[string]{dest: new(*string), field: fields.String.IntoPtr(new(*string))}},
				{name: "any", st: scanTarget[any]{dest: new(any), field: fields.Any.Into(new(any))}},
				{name: "[]byte", st: scanTarget[[]byte]{dest: new([]byte), field: fields.SliceByte.Into(new([]byte))}},
				{name: "[]byte ptr", st: scanTarget[[]byte]{dest: new(*[]byte), field: fields.SliceByte.Into(new([]byte))}},
				{name: "json.RawMessage", st: scanTarget[json.RawMessage]{dest: new(json.RawMessage), field: fields.JSONRawMessage.Into(new(json.RawMessage))}},
				{name: "json.RawMessage ptr", st: scanTarget[json.RawMessage]{dest: new(*json.RawMessage), field: fields.JSONRawMessage.Into(new(json.RawMessage))}},
				{name: "binary", st: scanTarget[encoding.BinaryUnmarshaler]{dest: new(binaryCapture), field: fields.BinaryUnmarshaler.Into(new(binaryCapture))}},
				{name: "sql.NullString", st: scanTarget[sql.NullString]{dest: new(sql.NullString), field: fields.SQLNullString.Into(new(sql.NullString))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullString), field: fields.SQLScanner.Into(new(sql.NullString))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "UUID",
			argToAppend: uuid.MustParse("11223344-5566-7788-99aa-bbccddeeff00"),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "uuid.UUID", st: scanTarget[uuid.UUID]{dest: new(uuid.UUID), field: fields.UUID.Into(new(uuid.UUID))}},
				{name: "uuid.UUID ptr", st: scanTarget[uuid.UUID]{dest: new(*uuid.UUID), field: fields.UUID.IntoPtr(new(*uuid.UUID))}},
				{name: "any", st: scanTarget[any]{dest: new(uuid.UUID), field: fields.Any.Into(new(uuid.UUID))}},
				{name: "string", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
				{name: "string ptr", st: scanTarget[string]{dest: new(*string), field: fields.String.IntoPtr(new(*string))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "IPv4",
			argToAppend: net.ParseIP("1.2.3.4"),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "net.IP", st: scanTarget[net.IP]{dest: new(net.IP), field: fields.NetIP.Into(new(net.IP))}},
				{name: "net.IP ptr", st: scanTarget[net.IP]{dest: new(*net.IP), field: fields.NetIP.IntoPtr(new(*net.IP))}},
				{name: "any", st: scanTarget[any]{dest: new(net.IP), field: fields.Any.Into(new(net.IP))}},
				{name: "string", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
				{name: "string ptr", st: scanTarget[string]{dest: new(*string), field: fields.String.IntoPtr(new(*string))}},
				{name: "netip.Addr", st: scanTarget[netip.Addr]{dest: new(netip.Addr), field: fields.NetIPAddr.Into(new(netip.Addr))}},
				{name: "netip.Addr ptr", st: scanTarget[netip.Addr]{dest: new(*netip.Addr), field: fields.NetIPAddr.IntoPtr(new(*netip.Addr))}},
				{name: "uint32", st: scanTarget[uint32]{dest: new(uint32), field: fields.UInt32.Into(new(uint32))}},
				{name: "uint32 ptr", st: scanTarget[uint32]{dest: new(*uint32), field: fields.UInt32.IntoPtr(new(*uint32))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "IPv6",
			argToAppend: net.ParseIP("2001:db8::1"),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "net.IP", st: scanTarget[net.IP]{dest: new(net.IP), field: fields.NetIP.Into(new(net.IP))}},
				{name: "net.IP ptr", st: scanTarget[net.IP]{dest: new(*net.IP), field: fields.NetIP.IntoPtr(new(*net.IP))}},
				{name: "any", st: scanTarget[any]{dest: new(net.IP), field: fields.Any.Into(new(net.IP))}},
				{name: "string", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
				{name: "string ptr", st: scanTarget[string]{dest: new(*string), field: fields.String.IntoPtr(new(*string))}},
				{name: "netip.Addr", st: scanTarget[netip.Addr]{dest: new(netip.Addr), field: fields.NetIPAddr.Into(new(netip.Addr))}},
				{name: "netip.Addr ptr", st: scanTarget[netip.Addr]{dest: new(*netip.Addr), field: fields.NetIPAddr.IntoPtr(new(*netip.Addr))}},
				{name: "[]byte", st: scanTarget[[]byte]{dest: new([]byte), field: fields.SliceByte.Into(new([]byte))}},
				{name: "[]byte ptr", st: scanTarget[[]byte]{dest: new(*[]byte), field: fields.SliceByte.Into(new([]byte))}},
				{name: "[16]byte", st: scanTarget[[16]byte]{dest: new([16]byte), field: fields.Bytes16.Into(new([16]byte))}},
				{name: "[16]byte ptr", st: scanTarget[[16]byte]{dest: new(*[16]byte), field: fields.Bytes16.Into(new([16]byte))}},
				{name: "proto.IPv6", st: scanTarget[any]{dest: new(proto.IPv6), field: fields.Any.Into(new(proto.IPv6))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "Date",
			argToAppend: time.Now(),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "time.Time", st: scanTarget[time.Time]{dest: new(time.Time), field: fields.Time.Into(new(time.Time))}},
				{name: "time.Time ptr", st: scanTarget[time.Time]{dest: new(*time.Time), field: fields.Time.IntoPtr(new(*time.Time))}},
				{name: "any", st: scanTarget[any]{dest: new(time.Time), field: fields.Any.Into(new(time.Time))}},
				{name: "sql.NullTime", st: scanTarget[sql.NullTime]{dest: new(sql.NullTime), field: fields.SQLNullTime.Into(new(sql.NullTime))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullTime), field: fields.SQLScanner.Into(new(sql.NullTime))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "Date32",
			argToAppend: time.Now(),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "time.Time", st: scanTarget[time.Time]{dest: new(time.Time), field: fields.Time.Into(new(time.Time))}},
				{name: "time.Time ptr", st: scanTarget[time.Time]{dest: new(*time.Time), field: fields.Time.IntoPtr(new(*time.Time))}},
				{name: "any", st: scanTarget[any]{dest: new(time.Time), field: fields.Any.Into(new(time.Time))}},
				{name: "sql.NullTime", st: scanTarget[sql.NullTime]{dest: new(sql.NullTime), field: fields.SQLNullTime.Into(new(sql.NullTime))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullTime), field: fields.SQLScanner.Into(new(sql.NullTime))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "DateTime",
			argToAppend: time.Now(),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "time.Time", st: scanTarget[time.Time]{dest: new(time.Time), field: fields.Time.Into(new(time.Time))}},
				{name: "time.Time ptr", st: scanTarget[time.Time]{dest: new(*time.Time), field: fields.Time.IntoPtr(new(*time.Time))}},
				{name: "any", st: scanTarget[any]{dest: new(time.Time), field: fields.Any.Into(new(time.Time))}},
				{name: "int64", st: scanTarget[int64]{dest: new(int64), field: fields.Int64.Into(new(int64))}},
				{name: "int64 ptr", st: scanTarget[int64]{dest: new(*int64), field: fields.Int64.IntoPtr(new(*int64))}},
				{name: "sql.NullTime", st: scanTarget[sql.NullTime]{dest: new(sql.NullTime), field: fields.SQLNullTime.Into(new(sql.NullTime))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullTime), field: fields.SQLScanner.Into(new(sql.NullTime))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "DateTime64(3)",
			argToAppend: time.Now(),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "time.Time", st: scanTarget[time.Time]{dest: new(time.Time), field: fields.Time.Into(new(time.Time))}},
				{name: "time.Time ptr", st: scanTarget[time.Time]{dest: new(*time.Time), field: fields.Time.IntoPtr(new(*time.Time))}},
				{name: "any", st: scanTarget[any]{dest: new(time.Time), field: fields.Any.Into(new(time.Time))}},
				{name: "int64", st: scanTarget[int64]{dest: new(int64), field: fields.Int64.Into(new(int64))}},
				{name: "int64 ptr", st: scanTarget[int64]{dest: new(*int64), field: fields.Int64.IntoPtr(new(*int64))}},
				{name: "sql.NullTime", st: scanTarget[sql.NullTime]{dest: new(sql.NullTime), field: fields.SQLNullTime.Into(new(sql.NullTime))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullTime), field: fields.SQLScanner.Into(new(sql.NullTime))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "Time",
			argToAppend: time.Second + 25*time.Millisecond,
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "time.Duration", st: scanTarget[time.Duration]{dest: new(time.Duration), field: fields.Duration.Into(new(time.Duration))}},
				{name: "time.Duration ptr", st: scanTarget[time.Duration]{dest: new(*time.Duration), field: fields.Duration.IntoPtr(new(*time.Duration))}},
				{name: "any", st: scanTarget[any]{dest: new(time.Duration), field: fields.Any.Into(new(time.Duration))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullInt64), field: fields.SQLScanner.Into(new(sql.NullInt64))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "Time64(3)",
			argToAppend: time.Second + 25*time.Millisecond,
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "time.Duration", st: scanTarget[time.Duration]{dest: new(time.Duration), field: fields.Duration.Into(new(time.Duration))}},
				{name: "time.Duration ptr", st: scanTarget[time.Duration]{dest: new(*time.Duration), field: fields.Duration.IntoPtr(new(*time.Duration))}},
				{name: "any", st: scanTarget[any]{dest: new(time.Duration), field: fields.Any.Into(new(time.Duration))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullInt64), field: fields.SQLScanner.Into(new(sql.NullInt64))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "Decimal(9,2)",
			argToAppend: decimal.RequireFromString("12.34"),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "decimal.Decimal", st: scanTarget[decimal.Decimal]{dest: new(decimal.Decimal), field: fields.Decimal.Into(new(decimal.Decimal))}},
				{name: "decimal.Decimal ptr", st: scanTarget[decimal.Decimal]{dest: new(*decimal.Decimal), field: fields.Decimal.IntoPtr(new(*decimal.Decimal))}},
				{name: "any", st: scanTarget[any]{dest: new(decimal.Decimal), field: fields.Any.Into(new(decimal.Decimal))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "Int128",
			argToAppend: big.NewInt(123456789),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "big.Int", st: scanTarget[big.Int]{dest: new(big.Int), field: fields.BigInt.Into(new(big.Int))}},
				{name: "big.Int ptr", st: scanTarget[big.Int]{dest: new(*big.Int), field: fields.BigInt.IntoPtr(new(*big.Int))}},
				{name: "any", st: scanTarget[any]{dest: new(big.Int), field: fields.Any.Into(new(big.Int))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "IntervalSecond",
			argToAppend: int64(5),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "string", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
				{name: "string ptr", st: scanTarget[string]{dest: new(*string), field: fields.String.IntoPtr(new(*string))}},
				{name: "any", st: scanTarget[any]{dest: new(string), field: fields.Any.Into(new(string))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "Enum8('a'=1,'b'=2)",
			argToAppend: "a",
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "string", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
				{name: "string ptr", st: scanTarget[string]{dest: new(*string), field: fields.String.IntoPtr(new(*string))}},
				{name: "any", st: scanTarget[any]{dest: new(string), field: fields.Any.Into(new(string))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullString), field: fields.SQLScanner.Into(new(sql.NullString))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "Enum16('x'=1000,'y'=2000)",
			argToAppend: "x",
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "string", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
				{name: "string ptr", st: scanTarget[string]{dest: new(*string), field: fields.String.IntoPtr(new(*string))}},
				{name: "any", st: scanTarget[any]{dest: new(string), field: fields.Any.Into(new(string))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullString), field: fields.SQLScanner.Into(new(sql.NullString))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "FixedString(4)",
			argToAppend: []byte("test"),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "[]byte", st: scanTarget[[]byte]{dest: new([]byte), field: fields.SliceByte.Into(new([]byte))}},
				{name: "string", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
				{name: "string ptr", st: scanTarget[string]{dest: new(*string), field: fields.String.IntoPtr(new(*string))}},
				{name: "any", st: scanTarget[any]{dest: new([]byte), field: fields.Any.Into(new([]byte))}},
				{name: "[4]byte", st: scanTarget[any]{dest: new([4]byte), field: fields.Any.Into(new([4]byte))}},
				{name: "binary", st: scanTarget[encoding.BinaryUnmarshaler]{dest: new(binaryCapture), field: fields.BinaryUnmarshaler.Into(new(binaryCapture))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullString), field: fields.SQLScanner.Into(new(sql.NullString))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "Point",
			argToAppend: orb.Point{1, 2},
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "orb.Point", st: scanTarget[orb.Point]{dest: new(orb.Point), field: fields.Point.Into(new(orb.Point))}},
				{name: "orb.Point ptr", st: scanTarget[orb.Point]{dest: new(*orb.Point), field: fields.Point.IntoPtr(new(*orb.Point))}},
				{name: "any", st: scanTarget[any]{dest: new(orb.Point), field: fields.Any.Into(new(orb.Point))}},
				{name: "incompatible", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
			},
		},
		{
			colType:     "Ring",
			argToAppend: orb.Ring{{1, 2}, {3, 4}, {1, 2}},
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "orb.Ring", st: scanTarget[orb.Ring]{dest: new(orb.Ring), field: fields.Ring.Into(new(orb.Ring))}},
				{name: "orb.Ring ptr", st: scanTarget[orb.Ring]{dest: new(*orb.Ring), field: fields.Ring.IntoPtr(new(*orb.Ring))}},
				{name: "any", st: scanTarget[any]{dest: new(orb.Ring), field: fields.Any.Into(new(orb.Ring))}},
				{name: "incompatible", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
			},
		},
		{
			colType:     "Polygon",
			argToAppend: orb.Polygon{{{1, 2}, {3, 4}, {1, 2}}},
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "orb.Polygon", st: scanTarget[orb.Polygon]{dest: new(orb.Polygon), field: fields.Polygon.Into(new(orb.Polygon))}},
				{name: "orb.Polygon ptr", st: scanTarget[orb.Polygon]{dest: new(*orb.Polygon), field: fields.Polygon.IntoPtr(new(*orb.Polygon))}},
				{name: "any", st: scanTarget[any]{dest: new(orb.Polygon), field: fields.Any.Into(new(orb.Polygon))}},
				{name: "incompatible", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
			},
		},
		{
			colType:     "MultiPolygon",
			argToAppend: orb.MultiPolygon{{{{1, 2}, {3, 4}, {1, 2}}}},
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "orb.MultiPolygon", st: scanTarget[orb.MultiPolygon]{dest: new(orb.MultiPolygon), field: fields.MultiPolygon.Into(new(orb.MultiPolygon))}},
				{name: "orb.MultiPolygon ptr", st: scanTarget[orb.MultiPolygon]{dest: new(*orb.MultiPolygon), field: fields.MultiPolygon.IntoPtr(new(*orb.MultiPolygon))}},
				{name: "any", st: scanTarget[any]{dest: new(orb.MultiPolygon), field: fields.Any.Into(new(orb.MultiPolygon))}},
				{name: "incompatible", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
			},
		},
		{
			colType:     "LineString",
			argToAppend: orb.LineString{{1, 2}, {3, 4}},
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "orb.LineString", st: scanTarget[orb.LineString]{dest: new(orb.LineString), field: fields.LineString.Into(new(orb.LineString))}},
				{name: "orb.LineString ptr", st: scanTarget[orb.LineString]{dest: new(*orb.LineString), field: fields.LineString.IntoPtr(new(*orb.LineString))}},
				{name: "any", st: scanTarget[any]{dest: new(orb.LineString), field: fields.Any.Into(new(orb.LineString))}},
				{name: "incompatible", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
			},
		},
		{
			colType:     "MultiLineString",
			argToAppend: orb.MultiLineString{{{1, 2}, {3, 4}}},
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "orb.MultiLineString", st: scanTarget[orb.MultiLineString]{dest: new(orb.MultiLineString), field: fields.MultiLineString.Into(new(orb.MultiLineString))}},
				{name: "orb.MultiLineString ptr", st: scanTarget[orb.MultiLineString]{dest: new(*orb.MultiLineString), field: fields.MultiLineString.IntoPtr(new(*orb.MultiLineString))}},
				{name: "any", st: scanTarget[any]{dest: new(orb.MultiLineString), field: fields.Any.Into(new(orb.MultiLineString))}},
				{name: "incompatible", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
			},
		},
		{
			colType:     "QBit(Float32, 3)",
			argToAppend: []float32{0.1, 0.2, 0.3},
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "[]float32", st: scanTarget[[]float32]{dest: new([]float32), field: fields.SliceFloat32.Into(new([]float32))}},
				{name: "[]float64", st: scanTarget[[]float64]{dest: new([]float64), field: fields.SliceFloat64.Into(new([]float64))}},
				{name: "[]float32 ptr", st: scanTarget[any]{dest: new(*[]float32), field: fields.Any.Into(new(*[]float32))}},
				{name: "any", st: scanTarget[any]{dest: new([]float32), field: fields.Any.Into(new([]float32))}},
				{name: "incompatible", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
			},
		},
		{
			colType:     "Nullable(Int8)",
			argToAppend: int8(1),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "int8", st: scanTarget[int8]{dest: new(int8), field: fields.Int8.Into(new(int8))}},
				{name: "int8 ptr", st: scanTarget[int8]{dest: new(*int8), field: fields.Int8.IntoPtr(new(*int8))}},
				{name: "any", st: scanTarget[any]{dest: new(int8), field: fields.Any.Into(new(int8))}},
				{name: "bool", st: scanTarget[bool]{dest: new(bool), field: fields.Bool.Into(new(bool))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullInt64), field: fields.SQLScanner.Into(new(sql.NullInt64))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "LowCardinality(String)",
			argToAppend: "low",
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "string", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
				{name: "string ptr", st: scanTarget[string]{dest: new(*string), field: fields.String.IntoPtr(new(*string))}},
				{name: "any", st: scanTarget[any]{dest: new(any), field: fields.Any.Into(new(any))}},
				{name: "sql.Scanner", st: scanTarget[sql.Scanner]{dest: new(sql.NullString), field: fields.SQLScanner.Into(new(sql.NullString))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "Array(Int32)",
			argToAppend: []int32{1, 2, 3},
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "[]int32", st: scanTarget[[]int32]{dest: new([]int32), field: fields.SliceInt32.Into(new([]int32))}},
				{name: "any", st: scanTarget[any]{dest: new([]int32), field: fields.Any.Into(new([]int32))}},
				{name: "incompatible", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
			},
		},
		{
			colType:     "Map(String, Int32)",
			argToAppend: map[string]int32{"a": 1, "b": 2},
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "map", st: scanTarget[any]{dest: new(map[string]int32), field: fields.Any.Into(new(map[string]int32))}},
				{name: "incompatible", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
			},
		},
		{
			colType:     "Tuple(String, Int64)",
			argToAppend: []any{"hello", int64(42)},
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "slice", st: scanTarget[any]{dest: new([]any), field: fields.Any.Into(new([]any))}},
				{name: "incompatible", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
			},
		},
		{
			colType:     "Dynamic",
			argToAppend: chcol.NewDynamicWithType("dyn", "String"),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "dynamic", st: scanTarget[chcol.Dynamic]{dest: new(chcol.Dynamic), field: fields.Dynamic.Into(new(chcol.Dynamic))}},
				{name: "string", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
				{name: "any", st: scanTarget[any]{dest: new(any), field: fields.Any.Into(new(any))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "Variant(String)",
			argToAppend: chcol.NewVariantWithType("variant", "String"),
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "variant", st: scanTarget[chcol.Variant]{dest: new(chcol.Variant), field: fields.Variant.Into(new(chcol.Variant))}},
				{name: "string", st: scanTarget[string]{dest: new(string), field: fields.String.Into(new(string))}},
				{name: "any", st: scanTarget[any]{dest: new(any), field: fields.Any.Into(new(any))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
		{
			colType:     "JSON",
			argToAppend: "{\"a\":1}",
			targets: []struct {
				name string
				st   interfaceScanTarget
			}{
				{name: "string", st: scanTarget[any]{dest: new(string), field: fields.Any.Into(new(string))}},
				{name: "[]byte", st: scanTarget[any]{dest: new([]byte), field: fields.Any.Into(new([]byte))}},
				{name: "incompatible", st: scanTarget[int16]{dest: new(int16), field: fields.Int16.Into(new(int16))}},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.colType, func(t *testing.T) {
			t.Parallel()

			col, err := Type(tc.colType).Column("test-column", sc)
			require.NoError(t, err)

			switch tc.colType {
			case "IntervalSecond":
				intervalCol := col.(*Interval)
				intervalCol.typedColumn.col.Append(tc.argToAppend.(int64))
			case "LowCardinality(String)":
				lowCol := col.(*LowCardinality)
				lowCol.key = keyUInt8
				lowCol.rows = 1
				require.NoError(t, lowCol.index.AppendRow(tc.argToAppend))
				lowCol.keys8.AppendRow(uint8(0))
			default:
				require.NoError(t, col.AppendRow(tc.argToAppend))
				switch typed := col.(type) {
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

			for _, target := range tc.targets {
				t.Run(target.name, func(t *testing.T) {
					t.Parallel()
					target.st.run(t, col)
				})
			}
		})
	}
}

// ==== utils for tests ===============

// binaryCapture is a simple type that implements encoding.BinaryUnmarshaler.
type binaryCapture struct {
	data []byte
}

func (b *binaryCapture) UnmarshalBinary(data []byte) error {
	b.data = append(b.data[:0], data...)
	return nil
}

// valueForCompare extracts the underlying value for comparison, dereferencing pointers and interfaces.
func valueForCompare(v any) any {
	rv := reflect.ValueOf(v)
	for {
		if !rv.IsValid() {
			return nil
		}
		switch rv.Kind() {
		case reflect.Interface, reflect.Ptr:
			if rv.IsNil() {
				return nil
			}
			rv = rv.Elem()
			continue
		default:
			return rv.Interface()
		}
	}
}
