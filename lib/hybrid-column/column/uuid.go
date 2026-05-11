package column

import (
	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"

	"github.com/google/uuid"
)

type UUID = TypedColumn[uuid.UUID, uuid.UUID]

// UUID
func initUUIDColumn(name string, t Type) (*UUID, error) {
	return &UUID{
		name:   name,
		chType: t,
		col:    &proto.ColUUID{},
		scanHooks: []hooks.ScanHook[uuid.UUID]{
			hooks.DefaultScanHook[uuid.UUID](hooks.DefaultRowFn),
			hooks.DefaultScanHook[string](uuidStringRowFn),
			hooks.SQLScanHook[uuid.UUID, uuid.UUID](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[uuid.UUID]{
			hooks.DefaultAppendHook[uuid.UUID](hooks.DefaultAppendFn),
			hooks.DefaultAppendHook[string](uuidStringAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[uuid.UUID]{
			hooks.DefaultAppendRowHook[uuid.UUID](hooks.DefaultAppendRowFn),
			hooks.DefaultAppendRowHook[string](uuidStringAppendRowFn),
		},
		// typed
		typedScanHooks: []hooks.TypedScanHook[uuid.UUID]{
			hooks.DefaultTypedScanHook[uuid.UUID](types.FieldTypeIDUUID, hooks.DefaultRowFn),
			hooks.DefaultTypedScanHook[string](types.FieldTypeIDString, uuidStringRowFn),
			hooks.SQLTypedScanHook[uuid.UUID, uuid.UUID](types.FieldTypeIDUUID, hooks.DefaultRowFn),
		},
		typedAppendRowHooks: []hooks.TypedAppendRowHook[uuid.UUID]{
			hooks.DefaultTypedAppendRowHook[uuid.UUID](types.FieldTypeIDUUID, hooks.DefaultAppendRowFn),
			hooks.DefaultTypedAppendRowHook[string](types.FieldTypeIDString, uuidStringAppendRowFn),
		},
	}, nil
}

// ==== UUID row fn ===================

func uuidStringRowFn(col proto.ColumnOf[uuid.UUID], row int) string {
	return col.Row(row).String()
}

// ==== UUID append fn ================

func uuidStringAppendFn(col proto.ColumnOf[uuid.UUID], values ...string) error {
	uuids := make([]uuid.UUID, len(values))
	for i, v := range values {
		u, err := uuid.Parse(v)
		if err != nil {
			return err
		}
		uuids[i] = u
	}
	col.AppendArr(uuids)
	return nil
}

func uuidStringAppendRowFn(col proto.ColumnOf[uuid.UUID], value string) error {
	u, err := uuid.Parse(value)
	if err != nil {
		return err
	}
	col.Append(u)
	return nil
}
