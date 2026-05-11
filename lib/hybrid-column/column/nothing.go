package column

import (
	"errors"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type Nothing = TypedColumn[any, proto.Nothing]

// Nothing
func initNothingColumn(name string, t Type) (*Nothing, error) {
	return &Nothing{
		name:   name,
		chType: t,
		col:    new(proto.ColNothing),
		scanHooks: []hooks.ScanHook[proto.Nothing]{
			hooks.DefaultScanHook[any](nothingRowsFn),
		},
		appendHooks: []hooks.AppendHook[proto.Nothing]{
			hooks.DefaultAppendHook[any](nothingAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[proto.Nothing]{
			hooks.DefaultAppendRowHook[any](nothingAppendRowFn),
		},
		// typed
		typedScanHooks: []hooks.TypedScanHook[proto.Nothing]{
			hooks.DefaultTypedScanHook[any](types.FieldTypeIDAny, nothingRowsFn),
		},
		typedAppendRowHooks: []hooks.TypedAppendRowHook[proto.Nothing]{
			hooks.DefaultTypedAppendRowHook[any](types.FieldTypeIDAny, nothingAppendRowFn),
		},
	}, nil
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

func nothingAppendRowFn(col proto.ColumnOf[proto.Nothing], value any) error {
	return &Error{
		ColumnType: "Nothing",
		Err:        errors.New("data type values can't be stored in tables"),
	}
}
