package column

import (
	"encoding"
	"fmt"
	"reflect"
	"unsafe"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/ClickHouse/clickhouse-go/v2/lib/binary"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type FixedString = Column[string, []byte]

func initFixedStringColumn(name string, t Type) (*FixedString, error) {
	typedCol, err := getFixedStringTypedColumn(t)
	if err != nil {
		return nil, err
	}
	return &FixedString{name: name, type_: t, typedColumn: typedCol}, nil
}

type protoColFixedStringWrapper struct {
	size int
	*proto.ColFixedStr
}

func (c *protoColFixedStringWrapper) Append(value []byte) {
	if value == nil {
		// If value is nil, append zero value.
		// Value here is nil if and only if it comes as zero value from Append(Row) hook, so we need to append correct zero value.
		value = make([]byte, c.size)
	}
	c.ColFixedStr.Append(value)
}

// FixedString
func getFixedStringTypedColumn(t Type) (typedColumn[string, []byte], error) {
	var size int
	if _, err := fmt.Sscanf(string(t), "FixedString(%d)", &size); err != nil {
		return typedColumn[string, []byte]{}, err
	}

	return typedColumn[string, []byte]{
		col: &protoColFixedStringWrapper{size: size, ColFixedStr: &proto.ColFixedStr{Size: size}},
		hooks: []hooks.Hook[[]byte]{
			hooks.DefaultHook(types.FieldTypeIDSliceByte, hooks.DefaultRowFn, fixedStringBytesSliceAppendFn(size)),
			hooks.DefaultHook(types.FieldTypeIDString, fixedStringStringRowFn, fixedStringStringAppendFn(size)),
			{
				ScanHook: func(col proto.ColumnOf[[]byte], dest any, row int) (bool, error) {
					// handle for *[n]byte
					if destT := reflect.TypeOf(dest); destT.Kind() == reflect.Pointer &&
						destT.Elem().Kind() == reflect.Array &&
						destT.Elem().Elem() == reflect.TypeOf(byte(0)) {
						destSize := destT.Elem().Len()
						if destSize != size {
							return true, &ColumnConverterError{
								Op:   "ScanRow",
								To:   fmt.Sprintf("%T", dest),
								From: "FixedString",
								Hint: fmt.Sprintf("invalid size %d, expect %d", destSize, size),
							}
						}
						rv := reflect.ValueOf(dest).Elem()
						reflect.Copy(rv, reflect.ValueOf(fixedStringStringRowFn(col, row)))

						return true, nil
					}
					return false, nil
				},
				AppendHook: func(col proto.ColumnOf[[]byte], values any) (bool, []uint8, error) {
					// handle for [][n]byte
					if valuesT := reflect.TypeOf(values); valuesT.Kind() == reflect.Slice && valuesT.Elem().Kind() == reflect.Array && valuesT.Elem().Elem() == reflect.TypeOf(byte(0)) {
						rv := reflect.ValueOf(values)
						for i := 0; i < rv.Len(); i++ {
							e := rv.Index(i)
							data := make([]byte, e.Len())
							reflect.Copy(reflect.ValueOf(data), e)

							if err := fixedStringAppendRowFnSafe(col, data); err != nil {
								return true, nil, err
							}
						}
						return true, make([]uint8, rv.Len()), nil
					}
					return false, nil, nil
				},
				AppendRowHook: func(col proto.ColumnOf[[]byte], value any) (bool, error) {
					// hanlde for [n]byte
					if valueT := reflect.TypeOf(value); valueT.Kind() == reflect.Array && valueT.Elem() == reflect.TypeOf(byte(0)) {
						if valueT.Len() != size {
							return true, &ColumnConverterError{
								Op:   "AppendRow",
								To:   "FixedString",
								From: fmt.Sprintf("%T", value),
								Hint: fmt.Sprintf("invalid size %d, expect %d", valueT.Len(), size),
							}
						}

						data := make([]byte, size)
						reflect.Copy(reflect.ValueOf(data), reflect.ValueOf(value))
						return true, fixedStringAppendRowFnSafe(col, data)
					}
					return false, nil
				},
			},
			{
				ScanHook: func(col proto.ColumnOf[[]byte], dest any, row int) (bool, error) {
					if d, ok := dest.(encoding.BinaryUnmarshaler); ok {
						return true, d.UnmarshalBinary(hooks.DefaultRowFn(col, row))
					}
					return false, nil
				},
				AppendHook: func(col proto.ColumnOf[[]byte], values any) (bool, []uint8, error) {
					if v, ok := values.(encoding.BinaryMarshaler); ok {
						data, err := v.MarshalBinary()
						if err != nil {
							return true, nil, err
						}
						if err := fixedStringAppendRowFnSafe(col, data); err != nil {
							return true, nil, err
						}

						var valueSize int
						if size != 0 {
							valueSize = len(data) / size
						}
						return true, make([]uint8, valueSize), nil
					}
					return false, nil, nil
				},
				AppendRowHook: func(col proto.ColumnOf[[]byte], value any) (bool, error) {
					if v, ok := value.(encoding.BinaryMarshaler); ok {
						data, err := v.MarshalBinary()
						if err != nil {
							return true, err
						}
						return true, fixedStringAppendRowFnSafe(col, data)
					} else if s, ok := v.(fmt.Stringer); ok {
						return true, fixedStringStringAppendFn(size)(col, s.String())
					}
					return false, nil
				},
				TypedScanHook: func(col proto.ColumnOf[[]byte], dest unsafe.Pointer, destTypeID uint8, row int) (bool, error) {
					if destTypeID == types.FieldTypeIDBinaryUnmarshaler {
						(*(*encoding.BinaryUnmarshaler)(dest)).UnmarshalBinary(hooks.DefaultRowFn(col, row))
						return true, nil
					}
					return false, nil
				},
				TypedAppendRowHook: func(col proto.ColumnOf[[]byte], value unsafe.Pointer, valueTypeID uint8) (bool, error) {
					switch valueTypeID {
					case types.FieldTypeIDBinaryMarshaler:
						(*(*encoding.BinaryUnmarshaler)(value)).UnmarshalBinary(*(*[]byte)(value))
						data, err := (*(*encoding.BinaryMarshaler)(value)).MarshalBinary()
						if err != nil {
							return true, err
						}
						return true, fixedStringAppendRowFnSafe(col, data)
					case types.FieldTypeIDStringer:
						return true, fixedStringStringAppendFn(size)(col, (*(*fmt.Stringer)(value)).String())
					default:
						return false, nil
					}
				},
			},
		},
		rowFn: fixedStringStringRowFn,
	}, nil
}

// ==== FixedString row fn ============

func fixedStringStringRowFn(col proto.ColumnOf[[]byte], i int) string {
	return string(col.Row(i))
}

// ==== FixedString append fn =========

// safeAppendRow appends the value to the underlying column with a length check.
// This re-implements the logic from ch-go but without the panic.
// It also fills unused space with zeros.
func fixedStringAppendRowFnSafe(col proto.ColumnOf[[]byte], value []byte) error {
	colFixedStr := col.(*protoColFixedStringWrapper).ColFixedStr
	if colFixedStr.Size == 0 {
		// If unset, use first value's length for the string size
		colFixedStr.Size = len(value)
	}

	if len(value) > colFixedStr.Size {
		return fmt.Errorf("input value with length %d exceeds FixedString(%d) capacity", len(value), colFixedStr.Size)
	}

	colFixedStr.Buf = append(colFixedStr.Buf, value...)

	// Fill the unused space of the fixed string with zeros
	padding := colFixedStr.Size - len(value)
	for i := 0; i < padding; i++ {
		colFixedStr.Buf = append(colFixedStr.Buf, 0)
	}
	return nil
}

func fixedStringBytesSliceAppendFn(size int) func(col proto.ColumnOf[[]byte], values ...[]byte) error {
	return func(col proto.ColumnOf[[]byte], values ...[]byte) error {
		for _, v := range values {
			var err error
			if n := len(v); n == 0 {
				err = fixedStringAppendRowFnSafe(col, nil)
			} else if n >= size {
				err = fixedStringAppendRowFnSafe(col, v[0:size])
			} else {
				err = fixedStringAppendRowFnSafe(col, v)
			}

			if err != nil {
				return err
			}
		}
		return nil
	}
}

func fixedStringStringAppendFn(size int) func(col proto.ColumnOf[[]byte], values ...string) error {
	return func(col proto.ColumnOf[[]byte], values ...string) error {
		for _, v := range values {
			if v == "" {
				if err := fixedStringAppendRowFnSafe(col, nil); err != nil {
					return err
				}
			} else {
				if err := fixedStringAppendRowFnSafe(col, binary.Str2Bytes(v, size)); err != nil {
					return err
				}
			}
		}
		return nil
	}
}
