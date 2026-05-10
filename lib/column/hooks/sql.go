package hooks

import (
	"database/sql"

	"github.com/ClickHouse/ch-go/proto"
)

func SQLScanHook[V any, C any](
	rowFn func(col proto.ColumnOf[C], row int) V,
) ScanHook[C] {
	return func(col proto.ColumnOf[C], dest any, row int) (bool, error) {
		if v, ok := dest.(sql.Scanner); ok {
			return true, v.Scan(rowFn(col, row))
		}
		return false, nil
	}
}
