package column

import (
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
	"github.com/ClickHouse/clickhouse-go/v2/lib/timezone"
)

const (
	defaultDateTimeFormatNoZone   = "2006-01-02 15:04:05"
	defaultDateTimeFormatWithZone = "2006-01-02 15:04:05 -07:00"

	defaultDateTime64FormatNoZone   = "2006-01-02 15:04:05.999999999"
	defaultDateTime64FormatWithZone = "2006-01-02 15:04:05.999999999 -07:00"
)

type (
	DateTime   = Column[time.Time, time.Time]
	DateTime64 = DateTime64Column
)

func initDateTimeColumn(name string, t Type, location *time.Location) (*DateTime, error) {
	typedCol, err := getDateTimeTypedColumn(t, location)
	if err != nil {
		return nil, err
	}
	return &DateTime{name: name, type_: t, typedColumn: typedCol}, nil
}

func initDateTime64Column(name string, t Type, location *time.Location) (*DateTime64, error) {
	typedCol, err := getDateTime64TypedColumn(t, location)
	if err != nil {
		return nil, err
	}
	return &DateTime64{Column[time.Time, time.Time]{name: name, type_: t, typedColumn: typedCol}}, nil
}

// DateTime
func getDateTimeTypedColumn(t Type, location *time.Location) (typedColumn[time.Time, time.Time], error) {
	if t != "DateTime" {
		name := strings.TrimSuffix(strings.TrimPrefix(string(t), "DateTime('"), "')")

		var err error
		location, err = timezone.Load(name)
		if err != nil {
			return typedColumn[time.Time, time.Time]{}, err
		}
	}

	return typedColumn[time.Time, time.Time]{
		col: &proto.ColDateTime{Location: location},
		hooks: []hooks.Hook[time.Time]{
			hooks.DefaultHook[time.Time](types.FieldTypeIDTime, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.DefaultHook(types.FieldTypeIDString, nil, dateTimeStringAppendFn),
			hooks.DefaultHook(types.FieldTypeIDInt64, dateTimeInt64RowFn, dateTimeInt64AppendFn),
			hooks.SQLNullHook[time.Time, sql.NullTime](types.FieldTypeIDTime, hooks.DefaultRowFn, hooks.DefaultAppendFn),
			hooks.Hook[time.Time]{
				AppendRowHook: func(col proto.ColumnOf[time.Time], value any) (bool, error) {
					if s, ok := value.(fmt.Stringer); ok {
						return true, dateTimeStringAppendFn(col, s.String())
					}
					return false, nil
				},
			},
		},
		rowFn: hooks.DefaultRowFn[time.Time],
	}, nil
}

// DateTime64
func getDateTime64TypedColumn(t Type, location *time.Location) (typedColumn[time.Time, time.Time], error) {
	col := &proto.ColDateTime64{}
	switch params := strings.Split(t.params(), ","); len(params) {
	case 2:
		precision, err := strconv.ParseInt(params[0], 10, 8)
		if err != nil {
			return typedColumn[time.Time, time.Time]{}, err
		}
		p := byte(precision)
		col.WithPrecision(proto.Precision(p))
		location, err = timezone.Load(params[1][2 : len(params[1])-1])
		if err != nil {
			return typedColumn[time.Time, time.Time]{}, err
		}
		col.WithLocation(location)
	case 1:
		precision, err := strconv.ParseInt(params[0], 10, 8)
		if err != nil {
			return typedColumn[time.Time, time.Time]{}, err
		}
		p := byte(precision)
		col.WithPrecision(proto.Precision(p))
		col.WithLocation(location)
	default:
		return typedColumn[time.Time, time.Time]{}, &UnsupportedColumnTypeError{t: t}
	}

	return typedColumn[time.Time, time.Time]{
		col: col,
		hooks: []hooks.Hook[time.Time]{
			hooks.DefaultHook(types.FieldTypeIDTime, dateTime64RowFn(location), hooks.DefaultAppendFn),
			hooks.DefaultHook(types.FieldTypeIDString, nil, dateTime64StringAppendFn),
			hooks.DefaultHook(types.FieldTypeIDInt64, dateTime64Int64RowFn(location), dateTime64Int64AppendFn),
			hooks.SQLNullHook[time.Time, sql.NullTime](types.FieldTypeIDTime, dateTime64RowFn(location), hooks.DefaultAppendFn),
			hooks.Hook[time.Time]{
				AppendRowHook: func(col proto.ColumnOf[time.Time], value any) (bool, error) {
					if s, ok := value.(fmt.Stringer); ok {
						return true, dateTime64StringAppendFn(col, s.String())
					}
					return false, nil
				},
			},
		},
		rowFn: dateTime64RowFn(location),
	}, nil
}

// ==== DateTime64Column ==============

// DateTime64Column is a wrapper for Column type that has Precision method.
type DateTime64Column struct {
	Column[time.Time, time.Time]
}

func (c *DateTime64Column) Precision() (int64, bool) {
	colDateTime64 := c.typedColumn.col.(*proto.ColDateTime64)
	return int64(colDateTime64.Precision), colDateTime64.PrecisionSet
}

// ==== Helper ========================

func parseDateTime(value string) (tv time.Time, err error) {
	if len(value) == 0 {
		return time.Time{}, nil
	}

	if tv, err = time.Parse(defaultDateTimeFormatWithZone, value); err == nil {
		return tv, nil
	}
	if tv, err = time.Parse(defaultDateTimeFormatNoZone, value); err == nil {
		return getTimeWithDifferentLocation(tv, time.Local), nil
	}
	return time.Time{}, err
}

func parseDateTime64(value string) (tv time.Time, err error) {
	if len(value) == 0 {
		return time.Time{}, nil
	}

	if tv, err = time.Parse(defaultDateTime64FormatWithZone, value); err == nil {
		return tv, nil
	}
	if tv, err = time.Parse(defaultDateTime64FormatNoZone, value); err == nil {
		return getTimeWithDifferentLocation(tv, time.Local), nil
	}
	return time.Time{}, err
}

// ==== DateTime row fn ===============

func dateTimeInt64RowFn(col proto.ColumnOf[time.Time], i int) int64 {
	return col.Row(i).Unix()
}

// ==== DateTime append fn ============

func dateTimeInt64AppendFn(col proto.ColumnOf[time.Time], values ...int64) error {
	for i := range values {
		col.Append(time.Unix(values[i], 0))
	}
	return nil
}

func dateTimeStringAppendFn(col proto.ColumnOf[time.Time], values ...string) error {
	for i := range values {
		v, err := parseDateTime(values[i])
		if err != nil {
			return err
		}
		col.Append(v)
	}
	return nil
}

// ==== DateTime64 row fn =============

func dateTime64RowFn(location *time.Location) func(col proto.ColumnOf[time.Time], i int) time.Time {
	return func(col proto.ColumnOf[time.Time], i int) time.Time {
		time := col.Row(i)
		if location != nil {
			time = time.In(location)
		}
		return time
	}
}

func dateTime64Int64RowFn(location *time.Location) func(col proto.ColumnOf[time.Time], i int) int64 {
	return func(col proto.ColumnOf[time.Time], i int) int64 {
		colDateTime64 := col.(*proto.ColDateTime64)
		return int64(proto.ToDateTime64(dateTime64RowFn(location)(col, i), colDateTime64.Precision))
	}
}

// ==== DateTime64 append fn ==========

func dateTime64Int64AppendFn(col proto.ColumnOf[time.Time], values ...int64) error {
	for i := range values {
		col.Append(time.UnixMilli(values[i]))
	}
	return nil
}

func dateTime64StringAppendFn(col proto.ColumnOf[time.Time], values ...string) error {
	for i := range values {
		v, err := parseDateTime64(values[i])
		if err != nil {
			return err
		}
		col.Append(v)
	}
	return nil
}
