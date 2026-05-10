package column

import (
	"database/sql"
	"encoding"
	"encoding/json"
	"fmt"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/ClickHouse/clickhouse-go/v2/lib/binary"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column/hooks"
)

type String = TypedColumn[string, string]

// String
func initStringColumn(name string, t Type) (*String, error) {
	return &String{
		name:   name,
		chType: t,
		col:    colStrProvider(name),
		scanHooks: []hooks.ScanHook[string]{
			hooks.DefaultScanHook[string](hooks.DefaultRowFn),
			hooks.DefaultScanHook[[]byte](stringSliceBytesRowFn),
			hooks.DefaultScanHook[json.RawMessage](stringJSONRawMessageRowFn),
			hooks.SQLNullScanHook[string, sql.NullString](hooks.DefaultRowFn),
			func(col proto.ColumnOf[string], dest any, row int) (bool, error) {
				if d, ok := dest.(encoding.BinaryUnmarshaler); ok {
					v := col.Row(row)
					return true, d.UnmarshalBinary(binary.Str2Bytes(v, len(v)))
				}
				return false, nil
			},
			hooks.SQLScanHook[string, string](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[string]{
			hooks.DefaultAppendHook[string](hooks.DefaultAppendFn),
			hooks.DefaultAppendHook[[]byte](stringSliceBytesAppendFn),
			hooks.DefaultAppendHook[json.RawMessage](stringSliceBytesAppendFn),
			hooks.SQLNullAppendHook[string, sql.NullString](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[string]{
			hooks.DefaultAppendRowHook[string](hooks.DefaultAppendRowFn),
			hooks.DefaultAppendRowHook[[]byte](stringSliceBytesAppendRowFn),
			hooks.DefaultAppendRowHook[json.RawMessage](stringSliceBytesAppendRowFn),
			hooks.SQLNullAppendRowHook[string, sql.NullString](hooks.DefaultAppendRowFn),
			func(col proto.ColumnOf[string], value any) (bool, error) {
				if s, ok := value.(fmt.Stringer); ok {
					col.Append(s.String())
					return true, nil
				}
				return false, nil
			},
		},
	}, nil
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

func stringSliceBytesAppendFn[T []byte | json.RawMessage](col proto.ColumnOf[string], values ...T) error {
	strings := make([]string, len(values))
	for i, v := range values {
		strings[i] = string(v)
	}
	col.AppendArr(strings)
	return nil
}

func stringSliceBytesAppendRowFn[T []byte | json.RawMessage](col proto.ColumnOf[string], value T) error {
	col.Append(string(value))
	return nil
}
