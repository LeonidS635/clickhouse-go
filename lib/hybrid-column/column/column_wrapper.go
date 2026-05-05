package column

import (
	"fmt"
	"reflect"
	"unsafe"

	"github.com/ClickHouse/ch-go/proto"
)

type ColumnWrapper struct {
	name    string
	type_   Type
	baseCol Interface
}

func (cw *ColumnWrapper) Name() string {
	return cw.name
}

func (cw *ColumnWrapper) Type() Type {
	return cw.type_
}

func (cw *ColumnWrapper) ScanType() reflect.Type {
	return cw.baseCol.ScanType()
}

func (cw *ColumnWrapper) Rows() int {
	return cw.baseCol.Rows()
}

func (cw *ColumnWrapper) Reset() {
	cw.baseCol.Reset()
}

func (cw *ColumnWrapper) Row(i int, ptr bool) any {
	return cw.baseCol.Row(i, ptr)
}

func (cw *ColumnWrapper) ScanRow(dest any, row int) error {
	return cw.baseCol.ScanRow(dest, row)
}

func (cw *ColumnWrapper) Append(values any) ([]uint8, error) {
	return cw.baseCol.Append(values)
}

func (cw *ColumnWrapper) AppendRow(value any) error {
	return cw.baseCol.AppendRow(value)
}

func (cw *ColumnWrapper) Decode(reader *proto.Reader, rows int) error {
	return cw.baseCol.Decode(reader, rows)
}

func (cw *ColumnWrapper) Encode(buffer *proto.Buffer) {
	cw.baseCol.Encode(buffer)
}

func (cw *ColumnWrapper) ReadStatePrefix(reader *proto.Reader) error {
	if serialize, ok := cw.baseCol.(CustomSerialization); ok {
		if err := serialize.ReadStatePrefix(reader); err != nil {
			return fmt.Errorf("failed to read prefix for %s base type %s: %w", cw.type_, cw.baseCol.Type(), err)
		}
	}

	return nil
}

func (cw *ColumnWrapper) WriteStatePrefix(buffer *proto.Buffer) error {
	if serialize, ok := cw.baseCol.(CustomSerialization); ok {
		if err := serialize.WriteStatePrefix(buffer); err != nil {
			return fmt.Errorf("failed to write prefix for %s base type %s: %w", cw.type_, cw.baseCol.Type(), err)
		}
	}

	return nil
}

// ===== Typed Field Approach implementation for Column Wrapper ===============

func (cw *ColumnWrapper) TypedScanRow(dest unsafe.Pointer, destTypeID uint8, row int) error {
	return cw.baseCol.TypedScanRow(dest, destTypeID, row)
}

func (cw *ColumnWrapper) TypedAppendRow(value unsafe.Pointer, valueTypeID uint8) error {
	return cw.baseCol.TypedAppendRow(value, valueTypeID)
}

// ============================================================================
