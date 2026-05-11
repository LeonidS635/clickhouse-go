package column

import (
	"encoding"
	"fmt"
	"reflect"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/ClickHouse/clickhouse-go/v2/lib/binary"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type FixedString = TypedColumn[string, []byte]

// FixedString
func initFixedStringColumn(name string, t Type) (*FixedString, error) {
	var size int
	if _, err := fmt.Sscanf(string(t), "FixedString(%d)", &size); err != nil {
		return nil, err
	}

	return &FixedString{
		name:   name,
		chType: t,
		col:    &protoColFixedStringWrapper{size: size, ColFixedStr: &proto.ColFixedStr{Size: size}},
		scanHooks: []hooks.ScanHook[[]byte]{
			hooks.DefaultScanHook[[]byte](hooks.DefaultRowFn),
			hooks.DefaultScanHook[string](fixedStringStringRowFn),
			func(col proto.ColumnOf[[]byte], dest any, row int) (bool, error) {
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
			hooks.BinaryUnmarshalerScanHook[[]byte](hooks.DefaultRowFn),
			hooks.SQLScanHook[string, []byte](fixedStringStringRowFn),
		},
		appendHooks: []hooks.AppendHook[[]byte]{
			hooks.DefaultAppendHook[[]byte](fixedStringBytesSliceAppendFn(size)),
			hooks.DefaultAppendHook[string](fixedStringStringAppendFn(size)),
			func(col proto.ColumnOf[[]byte], values any) (bool, []uint8, error) {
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
			func(col proto.ColumnOf[[]byte], values any) (bool, []uint8, error) {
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
		},
		appendRowHooks: []hooks.AppendRowHook[[]byte]{
			hooks.DefaultAppendRowHook[[]byte](fixedStringBytesSliceAppendRowFn(size)),
			hooks.DefaultAppendRowHook[string](fixedStringStringAppendRowFn(size)),
			func(col proto.ColumnOf[[]byte], value any) (bool, error) {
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
			hooks.BinaryMarshalerAppendRowHook[[]byte](fixedStringBytesSliceAppendRowFn(size)),
			hooks.StringerAppendRowHook[[]byte](fixedStringStringAppendRowFn(size)),
		},
		// typed
		typedScanHooks: []hooks.TypedScanHook[[]byte]{
			hooks.DefaultTypedScanHook[[]byte](types.FieldTypeIDSliceByte, hooks.DefaultRowFn),
			hooks.DefaultTypedScanHook[string](types.FieldTypeIDString, fixedStringStringRowFn),
			hooks.BinaryUnmarshalerTypedScanHook[[]byte](hooks.DefaultRowFn),
			hooks.SQLTypedScanHook[string, []byte](types.FieldTypeIDString, fixedStringStringRowFn),
		},
		typedAppendRowHooks: []hooks.TypedAppendRowHook[[]byte]{
			hooks.DefaultTypedAppendRowHook[[]byte](types.FieldTypeIDSliceByte, fixedStringBytesSliceAppendRowFn(size)),
			hooks.DefaultTypedAppendRowHook[string](types.FieldTypeIDString, fixedStringStringAppendRowFn(size)),
			hooks.BinaryMarshalerTypedAppendRowHook[[]byte](fixedStringBytesSliceAppendRowFn(size)),
			hooks.StringerTypedAppendRowHook[[]byte](fixedStringStringAppendRowFn(size)),
		},
	}, nil
}

// ==== protoColFixedStringWrapper ====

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

func fixedStringBytesSliceAppendRowFn(size int) func(col proto.ColumnOf[[]byte], value []byte) error {
	return func(col proto.ColumnOf[[]byte], value []byte) error {
		if n := len(value); n == 0 {
			return fixedStringAppendRowFnSafe(col, nil)
		} else if n >= size {
			return fixedStringAppendRowFnSafe(col, value[0:size])
		}
		return fixedStringAppendRowFnSafe(col, value)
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

func fixedStringStringAppendRowFn(size int) func(col proto.ColumnOf[[]byte], value string) error {
	return func(col proto.ColumnOf[[]byte], value string) error {
		if value == "" {
			return fixedStringAppendRowFnSafe(col, nil)
		}
		return fixedStringAppendRowFnSafe(col, binary.Str2Bytes(value, size))
	}
}
