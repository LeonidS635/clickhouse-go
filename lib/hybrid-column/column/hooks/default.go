package hooks

import (
	"unsafe"

	"github.com/ClickHouse/ch-go/proto"
)

func DefaultScanHook[V, C any](
	rowFn func(col proto.ColumnOf[C], row int) V,
) ScanHook[C] {
	return func(col proto.ColumnOf[C], dest any, row int) (bool, error) {
		switch d := dest.(type) {
		case *V:
			*d = rowFn(col, row)
		case **V:
			*d = new(V)
			**d = rowFn(col, row)
		default:
			return false, nil
		}

		return true, nil
	}
}

func DefaultAppendHook[V, C any](
	appendFn func(col proto.ColumnOf[C], values ...V) error,
) AppendHook[C] {
	return func(col proto.ColumnOf[C], values any) (bool, []uint8, error) {
		switch v := values.(type) {
		case []V:
			nulls := make([]uint8, len(v))
			return true, nulls, appendFn(col, v...)
		case []*V:
			nulls := make([]uint8, len(v))
			for i := range v {
				if v[i] != nil {
					if err := appendFn(col, *v[i]); err != nil {
						return true, nil, err
					}
				} else {
					nulls[i] = 1
					var zero C
					col.Append(zero)
				}
			}
			return true, nulls, nil
		default:
			return false, nil, nil
		}
	}
}

func DefaultAppendRowHook[V, C any](
	appendRowFn func(col proto.ColumnOf[C], value V) error,
) AppendRowHook[C] {
	return func(col proto.ColumnOf[C], value any) (bool, error) {
		switch v := value.(type) {
		case V:
			return true, appendRowFn(col, v)
		case *V:
			if v != nil {
				return true, appendRowFn(col, *v)
			}
			var zero C
			col.Append(zero)
			return true, nil
		case nil:
			var zero C
			col.Append(zero)
			return true, nil
		default:
			return false, nil
		}
	}
}

func DefaultTypedScanHook[V, C any](
	columnValueTypeID uint8,
	rowFn func(col proto.ColumnOf[C], row int) V,
) TypedScanHook[C] {
	return func(col proto.ColumnOf[C], dest unsafe.Pointer, destTypeID uint8, row int) (bool, error) {
		if destTypeID != columnValueTypeID {
			return false, nil
		}

		*(*V)(dest) = rowFn(col, row)
		return true, nil
	}
}

func DefaultTypedAppendRowHook[V, C any](
	columnValueTypeID uint8,
	appendRowFn func(col proto.ColumnOf[C], value V) error,
) TypedAppendRowHook[C] {
	return func(col proto.ColumnOf[C], value unsafe.Pointer, valueTypeID uint8) (bool, error) {
		if valueTypeID != columnValueTypeID {
			return false, nil
		}

		if value == nil {
			var zero C
			col.Append(zero)
			return true, nil
		}
		return true, appendRowFn(col, *(*V)(value))
	}
}
