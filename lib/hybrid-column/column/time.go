package column

import (
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type (
	Time   = Column[time.Duration, proto.Time32]
	Time64 = Column[time.Duration, proto.Time64]
)

func initTimeColumn(name string, t Type) (*Time, error) {
	typedCol := getTimeTypedColumn()
	return &Time{name: name, type_: t, typedColumn: typedCol}, nil
}

func initTime64Column(name string, t Type) (*Time64, error) {
	typedCol, err := getTime64TypedColumn(t)
	if err != nil {
		return nil, err
	}
	return &Time64{name: name, type_: t, typedColumn: typedCol}, nil
}

// Time
func getTimeTypedColumn() typedColumn[time.Duration, proto.Time32] {
	return typedColumn[time.Duration, proto.Time32]{
		col: &proto.ColTime{},
		hooks: []hooks.Hook[proto.Time32]{
			hooks.DefaultHook(types.FieldTypeIDDuration, timeDurationRowFn, timeDurationAppendFn),
		},
		rowFn: timeDurationRowFn,
	}
}

// Tim64
func getTime64TypedColumn(t Type) (typedColumn[time.Duration, proto.Time64], error) {
	// if no precision is given say just Time64 (instead of Time64(3|6|9))
	// it is treated as 3 (milliseconds)
	precision := int64(3)

	if strings.HasPrefix(string(t), "Time64(") {
		var err error
		params := strings.TrimSuffix(strings.TrimPrefix(string(t), "Time64("), ")")
		precision, err = strconv.ParseInt(params, 10, 8)
		if err != nil {
			return typedColumn[time.Duration, proto.Time64]{}, err
		}
	}
	p := byte(precision)

	return typedColumn[time.Duration, proto.Time64]{
		col: (&proto.ColTime64{}).WithPrecision(proto.Precision(p)),
		hooks: []hooks.Hook[proto.Time64]{
			hooks.DefaultHook(types.FieldTypeIDDuration, time64DurationRowFn, time64DurationAppendFn),
		},
		rowFn: time64DurationRowFn,
	}, nil
}

// ==== Time row/append fn ============

func timeDurationRowFn(col proto.ColumnOf[proto.Time32], row int) time.Duration {
	return col.Row(row).Duration()
}

func timeDurationAppendFn(col proto.ColumnOf[proto.Time32], values ...time.Duration) error {
	for i := range values {
		col.Append(proto.IntoTime32(values[i]))
	}
	return nil
}

// ==== Time64 row/append fn ==========

func time64DurationRowFn(col proto.ColumnOf[proto.Time64], row int) time.Duration {
	colTime := col.(*proto.ColTime64)
	return col.Row(row).ToDurationWithPrecision(colTime.Precision)
}

func time64DurationAppendFn(col proto.ColumnOf[proto.Time64], values ...time.Duration) error {
	colTime := col.(*proto.ColTime64)
	for i := range values {
		col.Append(proto.IntoTime64WithPrecision(values[i], colTime.Precision))
	}
	return nil
}
