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
	Time   = TypedColumn[time.Duration, proto.Time32]
	Time64 = TypedColumn[time.Duration, proto.Time64]
)

func initTimeColumn(name string, t Type) (*Time, error) {
	return &Time{
		name:   name,
		chType: t,
		col:    &proto.ColTime{},
		scanHooks: []hooks.ScanHook[proto.Time32]{
			hooks.DefaultScanHook[time.Duration](timeDurationRowFn),
			hooks.SQLScanHook[time.Duration, proto.Time32](timeDurationRowFn),
		},
		appendHooks: []hooks.AppendHook[proto.Time32]{
			hooks.DefaultAppendHook[time.Duration](timeDurationAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[proto.Time32]{
			hooks.DefaultAppendRowHook[time.Duration](timeDurationAppendRowFn),
		},
		// typed
		typedScanHooks: []hooks.TypedScanHook[proto.Time32]{
			hooks.DefaultTypedScanHook[time.Duration](types.FieldTypeIDDuration, timeDurationRowFn),
			hooks.SQLTypedScanHook[time.Duration, proto.Time32](types.FieldTypeIDDuration, timeDurationRowFn),
		},
		typedAppendRowHooks: []hooks.TypedAppendRowHook[proto.Time32]{
			hooks.DefaultTypedAppendRowHook[time.Duration](types.FieldTypeIDDuration, timeDurationAppendRowFn),
		},
	}, nil
}

// Tim64
func initTime64Column(name string, t Type) (*Time64, error) {
	// if no precision is given say just Time64 (instead of Time64(3|6|9))
	// it is treated as 3 (milliseconds)
	precision := int64(3)

	if strings.HasPrefix(string(t), "Time64(") {
		var err error
		params := strings.TrimSuffix(strings.TrimPrefix(string(t), "Time64("), ")")
		precision, err = strconv.ParseInt(params, 10, 8)
		if err != nil {
			return nil, err
		}
	}
	p := byte(precision)

	return &Time64{
		name:   name,
		chType: t,
		col:    (&proto.ColTime64{}).WithPrecision(proto.Precision(p)),
		scanHooks: []hooks.ScanHook[proto.Time64]{
			hooks.DefaultScanHook[time.Duration](time64DurationRowFn),
			hooks.SQLScanHook[time.Duration, proto.Time64](time64DurationRowFn),
		},
		appendHooks: []hooks.AppendHook[proto.Time64]{
			hooks.DefaultAppendHook[time.Duration](time64DurationAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[proto.Time64]{
			hooks.DefaultAppendRowHook[time.Duration](time64DurationAppendRowFn),
		},
		// typed
		typedScanHooks: []hooks.TypedScanHook[proto.Time64]{
			hooks.DefaultTypedScanHook[time.Duration](types.FieldTypeIDDuration, time64DurationRowFn),
			hooks.SQLTypedScanHook[time.Duration, proto.Time64](types.FieldTypeIDDuration, time64DurationRowFn),
		},
		typedAppendRowHooks: []hooks.TypedAppendRowHook[proto.Time64]{
			hooks.DefaultTypedAppendRowHook[time.Duration](types.FieldTypeIDDuration, time64DurationAppendRowFn),
		},
	}, nil
}

// ==== Time row/append fn ============

func timeDurationRowFn(col proto.ColumnOf[proto.Time32], row int) time.Duration {
	return col.Row(row).Duration()
}

func timeDurationAppendFn(col proto.ColumnOf[proto.Time32], values ...time.Duration) error {
	times := make([]proto.Time32, len(values))
	for i, v := range values {
		times[i] = proto.IntoTime32(v)
	}
	col.AppendArr(times)
	return nil
}

func timeDurationAppendRowFn(col proto.ColumnOf[proto.Time32], value time.Duration) error {
	col.Append(proto.IntoTime32(value))
	return nil
}

// ==== Time64 row/append fn ==========

func time64DurationRowFn(col proto.ColumnOf[proto.Time64], row int) time.Duration {
	colTime := col.(*proto.ColTime64)
	return col.Row(row).ToDurationWithPrecision(colTime.Precision)
}

func time64DurationAppendFn(col proto.ColumnOf[proto.Time64], values ...time.Duration) error {
	colTime := col.(*proto.ColTime64)
	times := make([]proto.Time64, len(values))
	for i, v := range values {
		times[i] = proto.IntoTime64WithPrecision(v, colTime.Precision)
	}
	col.AppendArr(times)
	return nil
}

func time64DurationAppendRowFn(col proto.ColumnOf[proto.Time64], value time.Duration) error {
	colTime := col.(*proto.ColTime64)
	col.Append(proto.IntoTime64WithPrecision(value, colTime.Precision))
	return nil
}
