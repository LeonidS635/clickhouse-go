package column

import (
	"database/sql"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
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
			hooks.DefaultHook[bool](types.FieldTypeIDBool, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.SQLNullHook[bool, sql.NullBool](types.FieldTypeIDBool, hooks.DefaultRowFn, hooks.DefaultAppendFn),
		},
		rowFn: hooks.DefaultRowFn[bool],
	}
}
