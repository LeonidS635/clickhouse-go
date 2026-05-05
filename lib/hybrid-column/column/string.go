package column

import (
	"database/sql"
	"encoding"
	"encoding/json"
	"fmt"
	"unsafe"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/ClickHouse/clickhouse-go/v2/lib/binary"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type String = Column[string, string]

func initStringColumn(name string, t Type) (*String, error) {
	typedCol := getStringTypedColumn(name)
	return &String{name: name, type_: t, typedColumn: typedCol}, nil
}

// String
func getStringTypedColumn(name string) typedColumn[string, string] {
	return typedColumn[string, string]{
		col: colStrProvider(name),
		hooks: []hooks.Hook[string]{
			hooks.DefaultHook[string](types.FieldTypeIDString, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.SQLNullHook[string, sql.NullString](types.FieldTypeIDString, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.DefaultHook(types.FieldTypeIDSliceByte, stringSliceBytesRowFn, stringSliceBytesAppendFn),
			hooks.DefaultHook(types.FieldTypeIDJSONRawMessage, stringJSONRawMessageRowFn, stringJSONRawMessageAppendFn),
			{
				ScanHook: func(col proto.ColumnOf[string], dest any, row int) (bool, error) {
					if d, ok := dest.(encoding.BinaryUnmarshaler); ok {
						v := col.Row(row)
						return true, d.UnmarshalBinary(binary.Str2Bytes(v, len(v)))
					}
					return false, nil
				},
				AppendRowHook: func(col proto.ColumnOf[string], value any) (bool, error) {
					if s, ok := value.(fmt.Stringer); ok {
						col.Append(s.String())
						return true, nil
					}
					return false, nil
				},
				TypedScanHook: func(col proto.ColumnOf[string], dest unsafe.Pointer, destTypeID uint8, row int) (bool, error) {
					if destTypeID == types.FieldTypeIDBinaryUnmarshaler {
						v := col.Row(row)
						(*(*encoding.BinaryUnmarshaler)(dest)).UnmarshalBinary(binary.Str2Bytes(v, len(v)))
						return true, nil
					}
					return false, nil
				},
				TypedAppendRowHook: func(col proto.ColumnOf[string], value unsafe.Pointer, valueTypeID uint8) (bool, error) {
					if valueTypeID == types.FieldTypeIDStringer {
						col.Append((*(*fmt.Stringer)(value)).String())
						return true, nil
					}
					return false, nil
				},
			},
		},
		rowFn: hooks.DefaultRowFn[string],
	}
}

// ==== String row fn =================

func stringSliceBytesRowFn(col proto.ColumnOf[string], row int) []byte {
	v := col.Row(row)
	return binary.Str2Bytes(v, len(v))
}

func stringJSONRawMessageRowFn(col proto.ColumnOf[string], row int) json.RawMessage {
	v := col.Row(row)
	return binary.Str2Bytes(v, len(v))
}

// ==== String append fn ==============

func stringSliceBytesAppendFn(col proto.ColumnOf[string], values ...[]byte) error {
	for i := range values {
		col.Append(string(values[i]))
	}
	return nil
}

func stringJSONRawMessageAppendFn(col proto.ColumnOf[string], values ...json.RawMessage) error {
	for i := range values {
		col.Append(string(values[i]))
	}
	return nil
}
