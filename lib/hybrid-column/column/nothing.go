package column

import (
	"errors"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type Nothing = Column[any, proto.Nothing]

func initNothingColumn(name string, t Type) (*Nothing, error) {
	typedCol := getNothingTypeColumn()
	return &Nothing{name: name, type_: t, typedColumn: typedCol}, nil
}

// Nothing
func getNothingTypeColumn() typedColumn[any, proto.Nothing] {
	return typedColumn[any, proto.Nothing]{
		col: new(proto.ColNothing),
		hooks: []hooks.Hook[proto.Nothing]{
			hooks.DefaultHook(types.FieldTypeIDAny, nothingRowsFn, nothingAppendFn),
		},
		rowFn: nothingRowsFn,
	}
}

// ==== Nothing row fn ================

func nothingRowsFn(col proto.ColumnOf[proto.Nothing], row int) any {
	return nil
}

// ==== Nothing append fn =============

func nothingAppendFn(col proto.ColumnOf[proto.Nothing], values ...any) error {
	return &Error{
		ColumnType: "Nothing",
		Err:        errors.New("data type values can't be stored in tables"),
	}
}
