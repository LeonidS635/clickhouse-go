package hooks

import (
	"unsafe"

	"github.com/ClickHouse/ch-go/proto"
)

type (
	scanHook[C any]      = func(col proto.ColumnOf[C], dest any, row int) (bool, error)
	appendHook[C any]    = func(col proto.ColumnOf[C], values any) (bool, []uint8, error)
	appendRowHook[C any] = func(col proto.ColumnOf[C], value any) (bool, error)

	// typed
	typedScanHook[C any]      = func(col proto.ColumnOf[C], dest unsafe.Pointer, destTypeID uint8, row int) (bool, error)
	typedAppendRowHook[C any] = func(col proto.ColumnOf[C], value unsafe.Pointer, valueTypeID uint8) (bool, error)
)

type Hook[C any] struct {
	ScanHook      scanHook[C]
	AppendHook    appendHook[C]
	AppendRowHook appendRowHook[C]

	// typed
	TypedScanHook      typedScanHook[C]
	TypedAppendRowHook typedAppendRowHook[C]
}
