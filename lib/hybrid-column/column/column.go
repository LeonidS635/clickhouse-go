package column

import (
	"reflect"
	"unsafe"

	"github.com/ClickHouse/ch-go/proto"
)

type Column[V, C any] struct {
	name        string
	type_       Type
	typedColumn typedColumn[V, C]
}

func (c *Column[V, C]) Name() string {
	return c.name
}

func (c *Column[V, C]) Type() Type {
	return c.type_
}

func (c *Column[V, C]) ScanType() reflect.Type {
	return c.typedColumn.scanType()
}

func (c *Column[V, C]) Rows() int {
	return c.typedColumn.rows()
}

func (c *Column[V, C]) Reset() {
	c.typedColumn.reset()
}

func (c *Column[V, C]) Row(i int, ptr bool) any {
	return c.typedColumn.row(i, ptr)
}

func (c *Column[V, C]) ScanRow(dest any, row int) error {
	return c.typedColumn.scanRow(c.type_, dest, row)
}

func (c *Column[V, C]) Append(values any) ([]uint8, error) {
	return c.typedColumn.append(c.type_, values)
}

func (c *Column[V, C]) AppendRow(value any) error {
	return c.typedColumn.appendRow(c.type_, value)
}

func (c *Column[V, C]) Decode(reader *proto.Reader, rows int) error {
	return c.typedColumn.decode(reader, rows)
}

func (c *Column[V, C]) Encode(buffer *proto.Buffer) {
	c.typedColumn.encode(buffer)
}

// ===== Typed Field Approach implementation for Column =======================

func (c *Column[V, C]) TypedScanRow(dest unsafe.Pointer, destTypeID uint8, row int) error {
	return c.typedColumn.typedScanRow(c.type_, dest, destTypeID, row)
}

func (c *Column[V, C]) TypedAppendRow(value unsafe.Pointer, valueTypeID uint8) error {
	return c.typedColumn.typedAppendRow(c.type_, value, valueTypeID)
}

// ============================================================================
