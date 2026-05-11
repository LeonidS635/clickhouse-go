package hooks

import (
	"database/sql"
	"database/sql/driver"
	"time"
	"unsafe"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type sqlNullable interface {
	sql.NullBool | sql.NullByte | sql.NullFloat64 | sql.NullInt16 | sql.NullInt32 | sql.NullInt64 | sql.NullString | sql.NullTime
	driver.Valuer
}

type sqlNullablePtr[T sqlNullable] interface {
	*T
	sql.Scanner
	driver.Valuer
}

// SQLNullScanHook is a hook that allows to scan sql.Null types.
// It supports generic sql.Null types (like sql.Null[String]) and specific ones (like sql.NullString) as well.
//
// V is the value type (like string), T is the sql.Null type (like sql.NullString), C is the column type (like string), PT is the pointer to sql.Null type (like *sql.NullString, is inferred by the compiler).
func SQLNullScanHook[V any, T sqlNullable, C any, PT sqlNullablePtr[T]](
	rowFn func(col proto.ColumnOf[C], row int) V,
) ScanHook[C] {
	return func(col proto.ColumnOf[C], dest any, row int) (bool, error) {
		switch d := dest.(type) {
		case *sql.Null[C]:
			return true, d.Scan(rowFn(col, row))
		case PT:
			return true, d.Scan(rowFn(col, row))
		default:
			return false, nil
		}
	}
}

// SQLNullAppendHook is a hook that allows to append sql.Null types.
// It supports generic sql.Null types (like sql.Null[String]) and specific ones (like sql.NullString) as well.
//
// V is the value type (like string), T is the sql.Null type (like sql.NullString), C is the column type (like string), PT is the pointer to sql.Null type (like *sql.NullString, is inferred by the compiler).
func SQLNullAppendHook[V any, T sqlNullable, C any, PT sqlNullablePtr[T]](
	appendFn func(col proto.ColumnOf[C], values ...V) error,
) AppendHook[C] {
	return func(col proto.ColumnOf[C], values any) (bool, []uint8, error) {
		var nulls []uint8
		switch v := values.(type) {
		case []sql.Null[V]:
			nulls = make([]uint8, len(v))
			convertedValues := make([]V, len(v))
			for i := range v {
				if v[i].Valid {
					convertedValues[i] = v[i].V
				}
			}
			return true, nulls, appendFn(col, convertedValues...)
		case []*sql.Null[V]:
			nulls = make([]uint8, len(v))
			convertedValues := make([]V, len(v))
			for i := range v {
				if v[i] == nil {
					nulls[i] = 1
				} else if v[i].Valid {
					convertedValues[i] = v[i].V
				}
			}
			return true, nulls, appendFn(col, convertedValues...)
		case []T:
			nulls = make([]uint8, len(v))
			convertedValues := make([]V, len(v))
			for i := range v {
				valueToAppend, ok := getValue[V](v[i])
				if !ok {
					return false, nil, nil
				}
				convertedValues[i] = valueToAppend
			}
			return true, nulls, appendFn(col, convertedValues...)
		case []PT:
			nulls = make([]uint8, len(v))
			convertedValues := make([]V, len(v))
			for i := range v {
				if v[i] == nil {
					nulls[i] = 1
				} else {
					valueToAppend, ok := getValue[V](v[i])
					if !ok {
						return false, nil, nil
					}
					convertedValues[i] = valueToAppend
				}
			}
			return true, nulls, appendFn(col, convertedValues...)
		default:
			return false, nil, nil
		}
	}
}

// SQLNullAppendRowHook is a hook that allows to append sql.Null types.
// It supports generic sql.Null types (like sql.Null[String]) and specific ones (like sql.NullString) as well.
//
// V is the value type (like string), T is the sql.Null type (like sql.NullString), C is the column type (like string), PT is the pointer to sql.Null type (like *sql.NullString, is inferred by the compiler).
func SQLNullAppendRowHook[V any, T sqlNullable, C any, PT sqlNullablePtr[T]](
	appendRowFn func(col proto.ColumnOf[C], value V) error,
) AppendRowHook[C] {
	return func(col proto.ColumnOf[C], value any) (bool, error) {
		switch v := value.(type) {
		case sql.Null[V]:
			if v.Valid {
				return true, appendRowFn(col, v.V)
			}
			var zero V
			return true, appendRowFn(col, zero)
		case *sql.Null[V]:
			if v != nil && v.Valid {
				return true, appendRowFn(col, v.V)
			}
			var zero V
			return true, appendRowFn(col, zero)
		case T:
			valueToAppend, ok := getValue[V](v)
			if !ok {
				return false, nil
			}
			return true, appendRowFn(col, valueToAppend)
		case PT:
			valueToAppend, ok := getValue[V](v)
			if !ok {
				return false, nil
			}
			return true, appendRowFn(col, valueToAppend)
		default:
			return false, nil
		}
	}
}

// ==== Typed Field Approach implementation for SQLNull ====

// SQLNullTypedScanHook is a typed hook that allows to scan sql.Null types.
// It supports only specific sql.Null types (like sql.NullString).
func SQLNullTypedScanHook[V any, C any](
	columnValueTypeID uint8,
	rowFn func(col proto.ColumnOf[C], row int) V,
) TypedScanHook[C] {
	return func(col proto.ColumnOf[C], dest unsafe.Pointer, destTypeID uint8, row int) (bool, error) {
		switch destTypeID {
		case types.FieldTypeIDSQLNullBool:
			if columnValueTypeID == types.FieldTypeIDBool {
				col := col.(proto.ColumnOf[bool])
				rowFn := any(rowFn).(func(col proto.ColumnOf[bool], row int) bool)

				(*sql.NullBool)(dest).Valid = true
				(*sql.NullBool)(dest).Bool = rowFn(col, row)
				return true, nil
			}
		case types.FieldTypeIDSQLNullInt16:
			if columnValueTypeID == types.FieldTypeIDInt16 {
				col := col.(proto.ColumnOf[int16])
				rowFn := any(rowFn).(func(col proto.ColumnOf[int16], row int) int16)

				(*sql.NullInt16)(dest).Valid = true
				(*sql.NullInt16)(dest).Int16 = rowFn(col, row)
				return true, nil
			}
		case types.FieldTypeIDSQLNullInt32:
			if columnValueTypeID == types.FieldTypeIDInt32 {
				col := col.(proto.ColumnOf[int32])
				rowFn := any(rowFn).(func(col proto.ColumnOf[int32], row int) int32)

				(*sql.NullInt32)(dest).Valid = true
				(*sql.NullInt32)(dest).Int32 = rowFn(col, row)
				return true, nil
			}
		case types.FieldTypeIDSQLNullInt64:
			if columnValueTypeID == types.FieldTypeIDInt64 {
				col := col.(proto.ColumnOf[int64])
				rowFn := any(rowFn).(func(col proto.ColumnOf[int64], row int) int64)

				(*sql.NullInt64)(dest).Valid = true
				(*sql.NullInt64)(dest).Int64 = rowFn(col, row)
				return true, nil
			}
		case types.FieldTypeIDSQLNullFloat64:
			if columnValueTypeID == types.FieldTypeIDFloat64 {
				col := col.(proto.ColumnOf[float64])
				rowFn := any(rowFn).(func(col proto.ColumnOf[float64], row int) float64)

				(*sql.NullFloat64)(dest).Valid = true
				(*sql.NullFloat64)(dest).Float64 = rowFn(col, row)
				return true, nil
			}
		case types.FieldTypeIDSQLNullTime:
			if columnValueTypeID == types.FieldTypeIDTime {
				col := col.(proto.ColumnOf[time.Time])
				rowFn := any(rowFn).(func(col proto.ColumnOf[time.Time], row int) time.Time)

				(*sql.NullTime)(dest).Valid = true
				(*sql.NullTime)(dest).Time = rowFn(col, row)
				return true, nil
			}
		case types.FieldTypeIDSQLNullString:
			if columnValueTypeID == types.FieldTypeIDString {
				col := col.(proto.ColumnOf[string])
				rowFn := any(rowFn).(func(col proto.ColumnOf[string], row int) string)

				(*sql.NullString)(dest).Valid = true
				(*sql.NullString)(dest).String = rowFn(col, row)
				return true, nil
			}
		}
		return false, nil
	}
}

// SQLNullTypedAppendRowHook is a typed hook that allows to append sql.Null types.
// It supports only specific sql.Null types (like sql.NullString).
func SQLNullTypedAppendRowHook[V any, C any](
	columnValueTypeID uint8,
	appendRowFn func(col proto.ColumnOf[C], value V) error,
) TypedAppendRowHook[C] {
	return func(col proto.ColumnOf[C], value unsafe.Pointer, valueTypeID uint8) (bool, error) {
		if value == nil {
			var zero V
			return true, appendRowFn(col, zero)
		}

		switch valueTypeID {
		case types.FieldTypeIDSQLNullBool:
			if columnValueTypeID == types.FieldTypeIDBool {
				boolValue := *(*sql.NullBool)(value)
				if !boolValue.Valid {
					var zero V
					return true, appendRowFn(col, zero)
				}

				col := col.(proto.ColumnOf[bool])
				appendRowFn := any(appendRowFn).(func(col proto.ColumnOf[bool], value bool) error)
				return true, appendRowFn(col, boolValue.Bool)
			}
		case types.FieldTypeIDSQLNullInt16:
			if columnValueTypeID == types.FieldTypeIDInt16 {
				int16Value := *(*sql.NullInt16)(value)
				if !int16Value.Valid {
					var zero V
					return true, appendRowFn(col, zero)
				}

				col := col.(proto.ColumnOf[int16])
				appendRowFn := any(appendRowFn).(func(col proto.ColumnOf[int16], value int16) error)
				return true, appendRowFn(col, int16Value.Int16)
			}
		case types.FieldTypeIDSQLNullInt32:
			if columnValueTypeID == types.FieldTypeIDInt32 {
				int32Value := *(*sql.NullInt32)(value)
				if !int32Value.Valid {
					var zero V
					return true, appendRowFn(col, zero)
				}

				col := col.(proto.ColumnOf[int32])
				appendRowFn := any(appendRowFn).(func(col proto.ColumnOf[int32], value int32) error)
				return true, appendRowFn(col, int32Value.Int32)
			}
		case types.FieldTypeIDSQLNullInt64:
			if columnValueTypeID == types.FieldTypeIDInt64 {
				int64Value := *(*sql.NullInt64)(value)
				if !int64Value.Valid {
					var zero V
					return true, appendRowFn(col, zero)
				}

				col := col.(proto.ColumnOf[int64])
				appendRowFn := any(appendRowFn).(func(col proto.ColumnOf[int64], value int64) error)
				return true, appendRowFn(col, int64Value.Int64)
			}
		case types.FieldTypeIDSQLNullFloat64:
			if columnValueTypeID == types.FieldTypeIDFloat64 {
				float64Value := *(*sql.NullFloat64)(value)
				if !float64Value.Valid {
					var zero V
					return true, appendRowFn(col, zero)
				}

				col := col.(proto.ColumnOf[float64])
				appendRowFn := any(appendRowFn).(func(col proto.ColumnOf[float64], value float64) error)
				return true, appendRowFn(col, float64Value.Float64)
			}
		case types.FieldTypeIDSQLNullTime:
			if columnValueTypeID == types.FieldTypeIDTime {
				timeValue := *(*sql.NullTime)(value)
				if !timeValue.Valid {
					var zero V
					return true, appendRowFn(col, zero)
				}

				col := col.(proto.ColumnOf[time.Time])
				appendRowFn := any(appendRowFn).(func(col proto.ColumnOf[time.Time], value time.Time) error)
				return true, appendRowFn(col, timeValue.Time)
			}
		case types.FieldTypeIDSQLNullString:
			if columnValueTypeID == types.FieldTypeIDString {
				stringValue := *(*sql.NullString)(value)
				if !stringValue.Valid {
					var zero V
					return true, appendRowFn(col, zero)
				}

				col := col.(proto.ColumnOf[string])
				appendRowFn := any(appendRowFn).(func(col proto.ColumnOf[string], value string) error)
				return true, appendRowFn(col, stringValue.String)
			}
		}
		return false, nil
	}
}

// ==== utils =========================

func getValue[T any](v driver.Valuer) (T, bool) {
	var zero T

	if v == nil {
		return zero, false
	}

	value, _ := v.Value() // sql.Null types never return an error from Value() method, so we can ignore it
	if value == nil {
		return zero, true
	}

	if value, ok := value.(T); ok {
		return value, true
	}

	// Method Value() for sql.NullInt16 and sql.NullInt32 returns int64, so we need to handle this case separately
	if i64, ok := value.(int64); ok {
		var result any
		switch any(zero).(type) {
		case int16:
			result = int16(i64)
		case int32:
			result = int32(i64)
		}
		if result != nil {
			if value, ok := result.(T); ok {
				return value, true
			}
		}
	}

	return zero, false
}
