package column

import (
	"errors"
	"fmt"
	"strings"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column/hooks"
)

type Interval = TypedColumn[string, int64]

// Interval
func initIntervalColumn(name string, t Type) (*Interval, error) {
	switch t {
	case "IntervalNanosecond", "IntervalMicrosecond", "IntervalMillisecond", "IntervalSecond", "IntervalMinute", "IntervalHour", "IntervalDay", "IntervalWeek", "IntervalMonth", "IntervalQuarter", "IntervalYear":
		return &Interval{
			name:   name,
			chType: t,
			col:    &proto.ColInt64{},
			scanHooks: []hooks.ScanHook[int64]{
				hooks.DefaultScanHook[string](intervalRowFn(t)),
			},
			appendHooks: []hooks.AppendHook[int64]{
				hooks.DefaultAppendHook[string](intervalAppendFn),
			},
			appendRowHooks: []hooks.AppendRowHook[int64]{
				hooks.DefaultAppendRowHook[string](intervalAppendRowFn),
			},
		}, nil
	}
	return nil, &UnsupportedColumnTypeError{t: t}
}

// ==== Interval row fn ===============

func intervalRowFn(t Type) func(col proto.ColumnOf[int64], row int) string {
	return func(col proto.ColumnOf[int64], row int) string {
		value := col.Row(row)

		str := fmt.Sprintf("%d %s", col.Row(row), strings.TrimPrefix(string(t), "Interval"))
		if value > 1 {
			str += "s"
		}
		return str
	}
}

// ==== Interval append fn ============

func intervalAppendFn(_ proto.ColumnOf[int64], _ ...string) error {
	return &Error{
		ColumnType: "Interval",
		Err:        errors.New("data type values can't be stored in tables"),
	}
}

func intervalAppendRowFn(col proto.ColumnOf[int64], value string) error {
	return &Error{
		ColumnType: "Interval",
		Err:        errors.New("data type values can't be stored in tables"),
	}
}
