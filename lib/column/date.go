package column

import (
	"database/sql"
	"fmt"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column/hooks"
)

const (
	defaultDateFormatNoZone   = "2006-01-02"
	defaultDateFormatWithZone = "2006-01-02 -07:00"
)

type (
	Date   = TypedColumn[time.Time, time.Time]
	Date32 = TypedColumn[time.Time, time.Time]
)

// Date
func initDateColumn(name string, t Type, location *time.Location) (*Date, error) {
	return &Date{
		name:   name,
		chType: t,
		col:    &proto.ColDate{},
		scanHooks: []hooks.ScanHook[time.Time]{
			hooks.DefaultScanHook[time.Time](timeTimeRowFn(location)),
			hooks.DefaultScanHook[string](timeStringRowFn(location)),
			hooks.SQLNullScanHook[time.Time, sql.NullTime](timeTimeRowFn(location)),
			hooks.SQLScanHook[time.Time, time.Time](timeTimeRowFn(location)),
		},
		appendHooks: []hooks.AppendHook[time.Time]{
			hooks.DefaultAppendHook[time.Time](hooks.DefaultAppendFn),
			hooks.DefaultAppendHook[string](timeStringAppendFn(location)),
			hooks.SQLNullAppendHook[time.Time, sql.NullTime](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[time.Time]{
			hooks.DefaultAppendRowHook[time.Time](hooks.DefaultAppendRowFn),
			hooks.DefaultAppendRowHook[string](timeStringAppendRowFn(location)),
			hooks.SQLNullAppendRowHook[time.Time, sql.NullTime](hooks.DefaultAppendRowFn),
			func(col proto.ColumnOf[time.Time], value any) (bool, error) {
				if v, ok := value.(fmt.Stringer); ok {
					return true, timeStringAppendRowFn(location)(col, v.String())
				}
				return false, nil
			},
		},
	}, nil
}

// Date32
func initDate32Column(name string, t Type, location *time.Location) (*Date32, error) {
	return &Date32{
		name:   name,
		chType: t,
		col:    &proto.ColDate32{},
		scanHooks: []hooks.ScanHook[time.Time]{
			hooks.DefaultScanHook[time.Time](timeTimeRowFn(location)),
			hooks.DefaultScanHook[string](timeStringRowFn(location)),
			hooks.SQLNullScanHook[time.Time, sql.NullTime](timeTimeRowFn(location)),
			hooks.SQLScanHook[time.Time, time.Time](timeTimeRowFn(location)),
		},
		appendHooks: []hooks.AppendHook[time.Time]{
			hooks.DefaultAppendHook[time.Time](hooks.DefaultAppendFn),
			hooks.DefaultAppendHook[string](timeStringAppendFn(location)),
			hooks.SQLNullAppendHook[time.Time, sql.NullTime](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[time.Time]{
			hooks.DefaultAppendRowHook[time.Time](hooks.DefaultAppendRowFn),
			hooks.DefaultAppendRowHook[string](timeStringAppendRowFn(location)),
			hooks.SQLNullAppendRowHook[time.Time, sql.NullTime](hooks.DefaultAppendRowFn),
			func(col proto.ColumnOf[time.Time], value any) (bool, error) {
				if v, ok := value.(fmt.Stringer); ok {
					return true, timeStringAppendRowFn(location)(col, v.String())
				}
				return false, nil
			},
		},
	}, nil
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

func timeStringAppendRowFn(location *time.Location) func(col proto.ColumnOf[time.Time], value string) error {
	return func(col proto.ColumnOf[time.Time], value string) error {
		v, err := parseDate(value, location)
		if err != nil {
			return err
		}
		col.Append(v)
		return nil
	}
}
