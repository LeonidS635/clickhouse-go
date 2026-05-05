package column

import (
	"errors"
	"fmt"
	"strings"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type Interval = Column[string, int64]

func initIntervalColumn(name string, t Type) (*Interval, error) {
	typedCol, err := getIntervalTypedColumn(t)
	if err != nil {
		return nil, err
	}
	return &Interval{name: name, type_: t, typedColumn: typedCol}, nil
}

// Interval
func getIntervalTypedColumn(t Type) (typedColumn[string, int64], error) {
	switch t {
	case "IntervalNanosecond", "IntervalMicrosecond", "IntervalMillisecond", "IntervalSecond", "IntervalMinute", "IntervalHour", "IntervalDay", "IntervalWeek", "IntervalMonth", "IntervalQuarter", "IntervalYear":
		return typedColumn[string, int64]{
			col: &proto.ColInt64{},
			hooks: []hooks.Hook[int64]{
				hooks.DefaultHook(types.FieldTypeIDString, intervalRowFn(t), intervalAppendFn),
			},
			rowFn: intervalRowFn(t),
		}, nil
	}
	return typedColumn[string, int64]{}, &UnsupportedColumnTypeError{
		t: t,
	}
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
