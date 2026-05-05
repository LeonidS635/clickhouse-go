package column

import (
	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"

	"github.com/google/uuid"
)

type UUID = Column[uuid.UUID, uuid.UUID]

func initUUIDColumn(name string, t Type) (*UUID, error) {
	typeCol := getUUIDTypedColumn()
	return &UUID{name: name, type_: t, typedColumn: typeCol}, nil
}

// UUID
func getUUIDTypedColumn() typedColumn[uuid.UUID, uuid.UUID] {
	return typedColumn[uuid.UUID, uuid.UUID]{
		col: &proto.ColUUID{},
		hooks: []hooks.Hook[uuid.UUID]{
			hooks.DefaultHook[uuid.UUID](types.FieldTypeIDUUID, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.DefaultHook(types.FieldTypeIDString, uuidStringRowFn, uuidStringAppendFn),
		},
		rowFn: hooks.DefaultRowFn[uuid.UUID],
	}
}

// ==== UUID row fn ===================

func uuidStringRowFn(col proto.ColumnOf[uuid.UUID], row int) string {
	return col.Row(row).String()
}

// ==== UUID append fn ================

func uuidStringAppendFn(col proto.ColumnOf[uuid.UUID], values ...string) error {
	for i := range values {
		u, err := uuid.Parse(values[i])
		if err != nil {
			return err
		}
		col.Append(u)
	}
	return nil
}
