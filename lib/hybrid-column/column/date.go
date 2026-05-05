package column

import (
	"database/sql"
	"fmt"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

const (
	defaultDateFormatNoZone   = "2006-01-02"
	defaultDateFormatWithZone = "2006-01-02 -07:00"
)

type (
	Date   = Column[time.Time, time.Time]
	Date32 = Column[time.Time, time.Time]
)

func initDateColumn(name string, t Type, location *time.Location) (*Date, error) {
	typeCol := getDateTypedColumn(location)
	return &Date{name: name, type_: t, typedColumn: typeCol}, nil
}

func initDate32Column(name string, t Type, location *time.Location) (*Date32, error) {
	typeCol := getDate32TypedColumn(location)
	return &Date32{name: name, type_: t, typedColumn: typeCol}, nil
}

// Date
func getDateTypedColumn(location *time.Location) typedColumn[time.Time, time.Time] {
	return typedColumn[time.Time, time.Time]{
		col: &proto.ColDate{},
		hooks: []hooks.Hook[time.Time]{
			hooks.DefaultHook(types.FieldTypeIDTime, timeTimeRowFn(location), hooks.DefaultAppendFn),
			hooks.DefaultHook(types.FieldTypeIDString, timeStringRowFn(location), timeStringAppendFn(location)),
			hooks.SQLNullHook[time.Time, sql.NullTime](types.FieldTypeIDTime, timeTimeRowFn(location), hooks.DefaultAppendFn),
			hooks.Hook[time.Time]{
				AppendRowHook: func(col proto.ColumnOf[time.Time], value any) (bool, error) {
					if v, ok := value.(fmt.Stringer); ok {
						return true, timeStringAppendFn(location)(col, v.String())
					}
					return false, nil
				},
			},
		},
		rowFn: timeTimeRowFn(location),
	}
}

// Date32
func getDate32TypedColumn(location *time.Location) typedColumn[time.Time, time.Time] {
	return typedColumn[time.Time, time.Time]{
		col: &proto.ColDate32{},
		hooks: []hooks.Hook[time.Time]{
			hooks.DefaultHook(types.FieldTypeIDTime, timeTimeRowFn(location), hooks.DefaultAppendFn),
			hooks.DefaultHook(types.FieldTypeIDString, timeStringRowFn(location), timeStringAppendFn(location)),
			hooks.SQLNullHook[time.Time, sql.NullTime](types.FieldTypeIDTime, timeTimeRowFn(location), hooks.DefaultAppendFn),
			hooks.Hook[time.Time]{
				AppendRowHook: func(col proto.ColumnOf[time.Time], value any) (bool, error) {
					if v, ok := value.(fmt.Stringer); ok {
						return true, timeStringAppendFn(location)(col, v.String())
					}
					return false, nil
				},
			},
		},
		rowFn: timeTimeRowFn(location),
	}
}

// ==== Date(32) row fn ===============

// getTimeWithDifferentLocation returns the same time but with different location, e.g.
// "2024-08-15 13:22:34 -03:00" will become "2024-08-15 13:22:34 +04:00".
func getTimeWithDifferentLocation(t time.Time, loc *time.Location) time.Time {
	year, month, day := t.Date()
	hour, minute, sec := t.Clock()

	return time.Date(year, month, day, hour, minute, sec, t.Nanosecond(), loc)
}

func timeTimeRowFn(location *time.Location) func(col proto.ColumnOf[time.Time], i int) time.Time {
	return func(col proto.ColumnOf[time.Time], i int) time.Time {
		t := col.Row(i)
		if location != nil && location != time.UTC {
			// proto.Date is normalized as time.Time with UTC timezone.
			// We make sure Date return from ClickHouse matches server timezone or user defined location.
			t = getTimeWithDifferentLocation(t, location)
		}
		return t
	}
}

func timeStringRowFn(location *time.Location) func(col proto.ColumnOf[time.Time], i int) string {
	return func(col proto.ColumnOf[time.Time], i int) string {
		t := col.Row(i)
		if location != nil && location != time.UTC {
			// proto.Date is normalized as time.Time with UTC timezone.
			// We make sure Date return from ClickHouse matches server timezone or user defined location.
			t = getTimeWithDifferentLocation(t, location)
		}
		return t.String()
	}
}

// ==== Date(32) append fn ============

func parseDate(value string, location *time.Location) (tv time.Time, err error) {
	if len(value) == 0 {
		return time.Time{}, nil
	}

	if location == nil {
		location = time.Local
	}
	if tv, err = time.Parse(defaultDateFormatWithZone, value); err == nil {
		return tv, nil
	}
	if tv, err = time.Parse(defaultDateFormatNoZone, value); err == nil {
		return getTimeWithDifferentLocation(tv, location), nil
	}
	return time.Time{}, err
}

func timeStringAppendFn(location *time.Location) func(col proto.ColumnOf[time.Time], values ...string) error {
	return func(col proto.ColumnOf[time.Time], values ...string) error {
		for i := range values {
			v, err := parseDate(values[i], location)
			if err != nil {
				return err
			}
			col.Append(v)
		}
		return nil
	}
}
