package hooks

import (
	"unsafe"

	"github.com/ClickHouse/ch-go/proto"
)

type (
	ScanHook[C any]      = func(col proto.ColumnOf[C], dest any, row int) (bool, error)
	AppendHook[C any]    = func(col proto.ColumnOf[C], values any) (bool, []uint8, error)
	AppendRowHook[C any] = func(col proto.ColumnOf[C], value any) (bool, error)

	// typed
	TypedScanHook[C any]      = func(col proto.ColumnOf[C], dest unsafe.Pointer, destTypeID uint8, row int) (bool, error)
	TypedAppendRowHook[C any] = func(col proto.ColumnOf[C], value unsafe.Pointer, valueTypeID uint8) (bool, error)
)
