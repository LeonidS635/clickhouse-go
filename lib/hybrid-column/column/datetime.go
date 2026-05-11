package column

import (
	"database/sql"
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
	DateTime   = TypedColumn[time.Time, time.Time]
	DateTime64 = DateTime64Column
)

// DateTime
func initDateTimeColumn(name string, t Type, location *time.Location) (*DateTime, error) {
	if t != "DateTime" {
		name := strings.TrimSuffix(strings.TrimPrefix(string(t), "DateTime('"), "')")

		var err error
		location, err = timezone.Load(name)
		if err != nil {
			return nil, err
		}
	}

	return &DateTime{
		name:   name,
		chType: t,
		col:    &proto.ColDateTime{Location: location},
		scanHooks: []hooks.ScanHook[time.Time]{
			hooks.DefaultScanHook[time.Time](hooks.DefaultRowFn),
			hooks.DefaultScanHook[int64](dateTimeInt64RowFn),
			hooks.SQLNullScanHook[time.Time, sql.NullTime](hooks.DefaultRowFn),
			hooks.SQLScanHook[time.Time, time.Time](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[time.Time]{
			hooks.DefaultAppendHook[time.Time](hooks.DefaultAppendFn),
			hooks.DefaultAppendHook[int64](dateTimeInt64AppendFn),
			hooks.DefaultAppendHook[string](dateTimeStringAppendFn),
			hooks.SQLNullAppendHook[time.Time, sql.NullTime](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[time.Time]{
			hooks.DefaultAppendRowHook[time.Time](hooks.DefaultAppendRowFn),
			hooks.DefaultAppendRowHook[int64](dateTimeInt64AppendRowFn),
			hooks.DefaultAppendRowHook[string](dateTimeStringAppendRowFn),
			hooks.SQLNullAppendRowHook[time.Time, sql.NullTime](hooks.DefaultAppendRowFn),
			hooks.StringerAppendRowHook[time.Time](dateTimeStringAppendRowFn),
		},
		// typed
		typedScanHooks: []hooks.TypedScanHook[time.Time]{
			hooks.DefaultTypedScanHook[time.Time](types.FieldTypeIDTime, hooks.DefaultRowFn),
			hooks.DefaultTypedScanHook[int64](types.FieldTypeIDInt64, dateTimeInt64RowFn),
			hooks.SQLNullTypedScanHook[time.Time, time.Time](types.FieldTypeIDTime, hooks.DefaultRowFn),
			hooks.SQLTypedScanHook[time.Time, time.Time](types.FieldTypeIDTime, hooks.DefaultRowFn),
		},
		typedAppendRowHooks: []hooks.TypedAppendRowHook[time.Time]{
			hooks.DefaultTypedAppendRowHook[time.Time](types.FieldTypeIDTime, hooks.DefaultAppendRowFn),
			hooks.DefaultTypedAppendRowHook[int64](types.FieldTypeIDInt64, dateTimeInt64AppendRowFn),
			hooks.DefaultTypedAppendRowHook[string](types.FieldTypeIDString, dateTimeStringAppendRowFn),
			hooks.SQLNullTypedAppendRowHook[time.Time, time.Time](types.FieldTypeIDTime, hooks.DefaultAppendRowFn),
			hooks.StringerTypedAppendRowHook[time.Time](dateTimeStringAppendRowFn),
		},
	}, nil
}

// DateTime64
func initDateTime64Column(name string, t Type, location *time.Location) (*DateTime64, error) {
	col := &proto.ColDateTime64{}
	switch params := strings.Split(t.params(), ","); len(params) {
	case 2:
		precision, err := strconv.ParseInt(params[0], 10, 8)
		if err != nil {
			return nil, err
		}
		p := byte(precision)
		col.WithPrecision(proto.Precision(p))
		location, err = timezone.Load(params[1][2 : len(params[1])-1])
		if err != nil {
			return nil, err
		}
		col.WithLocation(location)
	case 1:
		precision, err := strconv.ParseInt(params[0], 10, 8)
		if err != nil {
			return nil, err
		}
		p := byte(precision)
		col.WithPrecision(proto.Precision(p))
		col.WithLocation(location)
	default:
		return nil, &UnsupportedColumnTypeError{t: t}
	}

	return &DateTime64{
		TypedColumn: TypedColumn[time.Time, time.Time]{
			name:   name,
			chType: t,
			col:    col,
			scanHooks: []hooks.ScanHook[time.Time]{
				hooks.DefaultScanHook[time.Time](dateTime64RowFn(location)),
				hooks.DefaultScanHook[int64](dateTime64Int64RowFn(location)),
				hooks.SQLNullScanHook[time.Time, sql.NullTime](dateTime64RowFn(location)),
				hooks.SQLScanHook[time.Time, time.Time](dateTime64RowFn(location)),
			},
			appendHooks: []hooks.AppendHook[time.Time]{
				hooks.DefaultAppendHook[time.Time](hooks.DefaultAppendFn),
				hooks.DefaultAppendHook[int64](dateTime64Int64AppendFn),
				hooks.DefaultAppendHook[string](dateTime64StringAppendFn),
				hooks.SQLNullAppendHook[time.Time, sql.NullTime](hooks.DefaultAppendFn),
			},
			appendRowHooks: []hooks.AppendRowHook[time.Time]{
				hooks.DefaultAppendRowHook[time.Time](hooks.DefaultAppendRowFn),
				hooks.DefaultAppendRowHook[int64](dateTime64Int64AppendRowFn),
				hooks.DefaultAppendRowHook[string](dateTime64StringAppendRowFn),
				hooks.SQLNullAppendRowHook[time.Time, sql.NullTime](hooks.DefaultAppendRowFn),
				hooks.StringerAppendRowHook[time.Time](dateTime64StringAppendRowFn),
			},
			// typed
			typedScanHooks: []hooks.TypedScanHook[time.Time]{
				hooks.DefaultTypedScanHook[time.Time](types.FieldTypeIDTime, dateTime64RowFn(location)),
				hooks.DefaultTypedScanHook[int64](types.FieldTypeIDInt64, dateTime64Int64RowFn(location)),
				hooks.SQLNullTypedScanHook[time.Time, time.Time](types.FieldTypeIDTime, dateTime64RowFn(location)),
				hooks.SQLTypedScanHook[time.Time, time.Time](types.FieldTypeIDTime, dateTime64RowFn(location)),
			},
			typedAppendRowHooks: []hooks.TypedAppendRowHook[time.Time]{
				hooks.DefaultTypedAppendRowHook[time.Time](types.FieldTypeIDTime, hooks.DefaultAppendRowFn),
				hooks.DefaultTypedAppendRowHook[int64](types.FieldTypeIDInt64, dateTime64Int64AppendRowFn),
				hooks.DefaultTypedAppendRowHook[string](types.FieldTypeIDString, dateTime64StringAppendRowFn),
				hooks.SQLNullTypedAppendRowHook[time.Time, time.Time](types.FieldTypeIDTime, hooks.DefaultAppendRowFn),
				hooks.StringerTypedAppendRowHook[time.Time](dateTime64StringAppendRowFn),
			},
		},
	}, nil
}

// ==== DateTime64Column ==============

// DateTime64Column is a wrapper for Column type that has Precision method.
type DateTime64Column struct {
	TypedColumn[time.Time, time.Time]
}

func (c *DateTime64Column) Precision() (int64, bool) {
	colDateTime64 := c.TypedColumn.col.(*proto.ColDateTime64)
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

func dateTimeInt64AppendRowFn(col proto.ColumnOf[time.Time], value int64) error {
	col.Append(time.Unix(value, 0))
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

func dateTimeStringAppendRowFn(col proto.ColumnOf[time.Time], value string) error {
	v, err := parseDateTime(value)
	if err != nil {
		return err
	}
	col.Append(v)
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

func dateTime64Int64AppendRowFn(col proto.ColumnOf[time.Time], value int64) error {
	col.Append(time.UnixMilli(value))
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

func dateTime64StringAppendRowFn(col proto.ColumnOf[time.Time], value string) error {
	v, err := parseDateTime64(value)
	if err != nil {
		return err
	}
	col.Append(v)
	return nil
}
