package column

import (
	"database/sql"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column/hooks"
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
	}, nil
}
