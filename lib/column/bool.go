package column

import (
	"database/sql"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column/hooks"
)

type Bool = Column[bool, bool]

func initBoolColumn(name string, t Type) (*Bool, error) {
	typedCol := getBoolTypedColumn()
	return &Bool{name: name, type_: t, typedColumn: typedCol}, nil
}

// Bool
func getBoolTypedColumn() typedColumn[bool, bool] {
	return typedColumn[bool, bool]{
		col: &proto.ColBool{},
		hooks: []hooks.Hook[bool]{
			hooks.DefaultHook[bool](hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.SQLNullHook[bool, sql.NullBool](hooks.DefaultRowFn, hooks.DefaultAppendFn),
		},
		rowFn: hooks.DefaultRowFn[bool],
	}
}
