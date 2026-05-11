package column

import (
	"database/sql"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type Bool = TypedColumn[bool, bool]

// Bool
func initBoolColumn(name string, t Type) (*Bool, error) {
	return &Bool{
		name:   name,
		chType: t,
		col:    &proto.ColBool{},
		scanHooks: []hooks.ScanHook[bool]{
			hooks.DefaultScanHook[bool](hooks.DefaultRowFn),
			hooks.SQLNullScanHook[bool, sql.NullBool](hooks.DefaultRowFn),
			hooks.SQLScanHook[bool, bool](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[bool]{
			hooks.DefaultAppendHook[bool](hooks.DefaultAppendFn),
			hooks.SQLNullAppendHook[bool, sql.NullBool](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[bool]{
			hooks.DefaultAppendRowHook[bool](hooks.DefaultAppendRowFn),
			hooks.SQLNullAppendRowHook[bool, sql.NullBool](hooks.DefaultAppendRowFn),
		},
		// typed
		typedScanHooks: []hooks.TypedScanHook[bool]{
			hooks.DefaultTypedScanHook[bool](types.FieldTypeIDBool, hooks.DefaultRowFn),
			hooks.SQLNullTypedScanHook[bool, bool](types.FieldTypeIDBool, hooks.DefaultRowFn),
			hooks.SQLTypedScanHook[bool, bool](types.FieldTypeIDBool, hooks.DefaultRowFn),
		},
		typedAppendRowHooks: []hooks.TypedAppendRowHook[bool]{
			hooks.DefaultTypedAppendRowHook[bool](types.FieldTypeIDBool, hooks.DefaultAppendRowFn),
			hooks.SQLNullTypedAppendRowHook[bool, bool](types.FieldTypeIDBool, hooks.DefaultAppendRowFn),
		},
	}, nil
}
