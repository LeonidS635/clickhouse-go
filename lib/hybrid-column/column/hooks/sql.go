package hooks

import (
	"database/sql"
	"unsafe"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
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

func SQLTypedScanHook[V any, C any](
	columnValueTypeID uint8,
	rowFn func(col proto.ColumnOf[C], row int) V,
) TypedScanHook[C] {
	return func(col proto.ColumnOf[C], dest unsafe.Pointer, destTypeID uint8, row int) (bool, error) {
		if destTypeID == types.FieldTypeIDSQLScanner {
			return true, (*(*sql.Scanner)(dest)).Scan(rowFn(col, row))
		}
		return false, nil
	}
}
