package hooks

import (
	"unsafe"

	"github.com/ClickHouse/ch-go/proto"
)

func DefaultHook[V, C any](
	columnValueTypeID uint8,
	rowFn func(col proto.ColumnOf[C], row int) V,
	appendFn func(col proto.ColumnOf[C], values ...V) error,
) Hook[C] {
	return Hook[C]{
		ScanHook: func(col proto.ColumnOf[C], dest any, row int) (bool, error) {
			if rowFn == nil {
				return false, nil
			}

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
		},
		AppendHook: func(col proto.ColumnOf[C], values any) (bool, []uint8, error) {
			if appendFn == nil {
				return false, nil, nil
			}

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
		},
		AppendRowHook: func(col proto.ColumnOf[C], value any) (bool, error) {
			if appendFn == nil {
				return false, nil
			}

			switch v := value.(type) {
			case V:
				return true, appendFn(col, v)
			case *V:
				if v != nil {
					return true, appendFn(col, *v)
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
		},
		TypedScanHook: func(col proto.ColumnOf[C], dest unsafe.Pointer, destTypeID uint8, row int) (bool, error) {
			if rowFn == nil || destTypeID != columnValueTypeID {
				return false, nil
			}

			*(*V)(dest) = rowFn(col, row)
			return true, nil
		},
		TypedAppendRowHook: func(col proto.ColumnOf[C], value unsafe.Pointer, valueTypeID uint8) (bool, error) {
			if appendFn == nil || valueTypeID != columnValueTypeID {
				return false, nil
			}

			if value == nil {
				var zero C
				col.Append(zero)
				return true, nil
			}
			return true, appendFn(col, *(*V)(value))
		},
	}
}
