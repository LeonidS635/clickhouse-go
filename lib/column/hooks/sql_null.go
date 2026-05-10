package hooks

import (
	"database/sql"
	"database/sql/driver"

	"github.com/ClickHouse/ch-go/proto"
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
