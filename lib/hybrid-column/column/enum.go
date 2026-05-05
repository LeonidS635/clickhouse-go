package column

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

const (
	enum8Type  = "Enum8"
	enum16Type = "Enum16"
)

type (
	Enum8  = Column[string, proto.Enum8]
	Enum16 = Column[string, proto.Enum16]
)

func initEnum8Column(name string, t Type) (*Enum8, error) {
	typedCol, err := getEnum8TypedColumn(t)
	if err != nil {
		return nil, err
	}
	return &Enum8{name: name, type_: t, typedColumn: typedCol}, nil
}

func initEnum16Column(name string, t Type) (*Enum16, error) {
	typedCol, err := getEnum16TypedColumn(t)
	if err != nil {
		return nil, err
	}
	return &Enum16{name: name, type_: t, typedColumn: typedCol}, nil
}

// Enum8
func getEnum8TypedColumn(t Type) (typedColumn[string, proto.Enum8], error) {
	_, values, indexes, valid := extractEnumNamedValues(t)
	if !valid {
		return typedColumn[string, proto.Enum8]{}, &Error{
			ColumnType: string(t),
			Err:        errors.New("invalid Enum"),
		}
	}

	var enumValuesBitset [4]uint64

	numberByValue := make(map[string]proto.Enum8, len(values))
	valueByNumber := make(map[proto.Enum8]string, len(values))
	for i := range values {
		idx := int8(indexes[i])
		numberByValue[values[i]] = proto.Enum8(idx)
		valueByNumber[proto.Enum8(idx)] = values[i]

		enumValuesBitset[uint8(idx)>>6] |= 1 << (idx & 63)
	}

	return typedColumn[string, proto.Enum8]{
		col: &proto.ColEnum8{},
		hooks: []hooks.Hook[proto.Enum8]{
			hooks.DefaultHook(types.FieldTypeIDString, enumRowFn(valueByNumber), enumAppendFn(t, numberByValue)),
			hooks.DefaultHook(types.FieldTypeIDInt8, nil, enum8IntAppendFn[int8](t, enumValuesBitset)),
			hooks.DefaultHook(types.FieldTypeIDInt, nil, enum8IntAppendFn[int](t, enumValuesBitset)),
			hooks.Hook[proto.Enum8]{
				AppendRowHook: func(col proto.ColumnOf[proto.Enum8], value any) (bool, error) {
					if s, ok := value.(fmt.Stringer); ok {
						return true, enumAppendFn(t, numberByValue)(col, s.String())
					}
					return false, nil
				},
			},
		},
		rowFn: enumRowFn(valueByNumber),
	}, nil
}

// Enum16
func getEnum16TypedColumn(t Type) (typedColumn[string, proto.Enum16], error) {
	_, values, indexes, valid := extractEnumNamedValues(t)
	if !valid {
		return typedColumn[string, proto.Enum16]{}, &Error{
			ColumnType: string(t),
			Err:        errors.New("invalid Enum"),
		}
	}

	minEnum := int16(math.MaxInt16)
	maxEnum := int16(math.MinInt16)

	numberByValue := make(map[string]proto.Enum16, len(values))
	valueByNumber := make(map[proto.Enum16]string, len(values))
	for i := range values {
		idx := int16(indexes[i])
		numberByValue[values[i]] = proto.Enum16(idx)
		valueByNumber[proto.Enum16(idx)] = values[i]

		if idx < minEnum {
			minEnum = idx
		}
		if idx > maxEnum {
			maxEnum = idx
		}
	}

	continuous := (maxEnum-minEnum)+1 == int16(len(valueByNumber))

	return typedColumn[string, proto.Enum16]{
		col: &proto.ColEnum16{},
		hooks: []hooks.Hook[proto.Enum16]{
			hooks.DefaultHook(types.FieldTypeIDString, enumRowFn(valueByNumber), enumAppendFn(t, numberByValue)),
			hooks.DefaultHook(types.FieldTypeIDInt16, nil, enum16Int16AppendFn(t, valueByNumber, minEnum, maxEnum, continuous)),
			hooks.DefaultHook(types.FieldTypeIDInt, nil, enum16IntAppendFn(t, valueByNumber)),
			hooks.Hook[proto.Enum16]{
				AppendRowHook: func(col proto.ColumnOf[proto.Enum16], value any) (bool, error) {
					if s, ok := value.(fmt.Stringer); ok {
						return true, enumAppendFn(t, numberByValue)(col, s.String())
					}
					return false, nil
				},
			},
		},
		rowFn: enumRowFn(valueByNumber),
	}, nil
}

// ==== Enum8/16 row fn ===============

func enumRowFn[T proto.Enum8 | proto.Enum16](valueByNumber map[T]string) func(col proto.ColumnOf[T], row int) string {
	return func(col proto.ColumnOf[T], row int) string {
		return valueByNumber[col.Row(row)]
	}
}

// ==== Enum8/16 append fn ============

func enumAppendFn[T proto.Enum8 | proto.Enum16](t Type, numberByValue map[string]T) func(col proto.ColumnOf[T], values ...string) error {
	return func(col proto.ColumnOf[T], values ...string) error {
		for i := range values {
			val, ok := numberByValue[values[i]]
			if !ok {
				return &Error{
					Err:        fmt.Errorf("unknown element %q", values[i]),
					ColumnType: string(t),
				}
			}
			col.Append(val)
		}
		return nil
	}
}

func enum8IntAppendFn[T int | int8](t Type, enumValuesBitset [4]uint64) func(col proto.ColumnOf[proto.Enum8], values ...T) error {
	return func(col proto.ColumnOf[proto.Enum8], values ...T) error {
		for _, v := range values {
			if enumValuesBitset[uint8(v)>>6]&(1<<(v&63)) == 0 {
				return &Error{
					Err:        fmt.Errorf("unknown element %v", v),
					ColumnType: string(t),
				}
			}
			col.Append(proto.Enum8(v))
		}
		return nil
	}
}

func enum16IntAppendFn(t Type, valuesByNumber map[proto.Enum16]string) func(col proto.ColumnOf[proto.Enum16], values ...int) error {
	return func(col proto.ColumnOf[proto.Enum16], values ...int) error {
		for i := range values {
			v := proto.Enum16(values[i])
			if _, ok := valuesByNumber[v]; !ok {
				return &Error{
					Err:        fmt.Errorf("unknown element %v", values[i]),
					ColumnType: string(t),
				}
			}
			col.Append(v)
		}
		return nil
	}
}

func enum16Int16AppendFn(t Type, valuesByNumber map[proto.Enum16]string, minEnum, maxEnum int16, continuous bool) func(col proto.ColumnOf[proto.Enum16], values ...int16) error {
	return func(col proto.ColumnOf[proto.Enum16], values ...int16) error {
		for _, v := range values {
			if continuous && v >= minEnum && v <= maxEnum {
				col.Append(proto.Enum16(v))
			} else {
				return enum16IntAppendFn(t, valuesByNumber)(col, int(v))
			}
		}
		return nil
	}
}

// ==== Extract params helper =========

func extractEnumNamedValues(t Type) (typ string, values []string, indexes []int, valid bool) {
	src := []byte(t)

	var bracketOpen, stringOpen bool

	var foundValueOffset int
	var foundValueLen int
	var skippedValueTokens []int
	var indexFound bool
	var valueFound bool
	var valueIndex = 0

	for c := 0; c < len(src); c++ {
		token := src[c]

		switch {
		// open bracket found, capture the type
		case token == '(' && !stringOpen:
			typ = string(src[:c])

			// Ignore everything captured as non-enum type
			if typ != enum8Type && typ != enum16Type {
				return
			}

			bracketOpen = true
		// when inside a bracket, we can start capture value inside single quotes
		case bracketOpen && token == '\'' && !stringOpen:
			foundValueOffset = c + 1
			stringOpen = true
		// close the string and capture the value
		case token == '\'' && stringOpen:
			stringOpen = false
			foundValueLen = c - foundValueOffset
			valueFound = true
		// escape character, skip the next character
		case token == '\\' && stringOpen:
			skippedValueTokens = append(skippedValueTokens, c-foundValueOffset)
			c++
		// capture optional index. `=` token is followed with an integer index
		case token == '=' && !stringOpen:
			if !valueFound {
				return
			}
			indexStart := c + 1
			// find the end of the index, it's either a comma or a closing bracket
			for _, token := range src[indexStart:] {
				if token == ',' || token == ')' {
					break
				}
				c++
			}

			idx, err := strconv.Atoi(string(bytes.TrimSpace(src[indexStart : c+1])))
			if err != nil {
				return
			}
			valueIndex = idx
			indexFound = true
		// capture the value and index when a comma or closing bracket is found
		case (token == ',' || token == ')') && !stringOpen:
			if !valueFound {
				return
			}
			// if no index was found for current value, increment the value index
			// e.g. Enum8('a','b') is equivalent to Enum8('a'=1,'b'=2)
			// or Enum8('a'=3,'b') is equivalent to Enum8('a'=3,'b'=4)
			// so if no index is provided, we increment the value index
			if !indexFound {
				valueIndex++
			}

			// if the index is out of range, return
			if (typ == enum8Type && valueIndex > math.MaxUint8) ||
				(typ == enum16Type && valueIndex > math.MaxUint16) {
				return
			}

			foundName := src[foundValueOffset : foundValueOffset+foundValueLen]
			for _, skipped := range skippedValueTokens {
				foundName = append(foundName[:skipped], foundName[skipped+1:]...)
			}

			indexes = append(indexes, valueIndex)
			values = append(values, string(foundName))
			indexFound = false
			valueFound = false
		}
	}

	// Enum type must have at least one value
	if len(indexes) == 0 {
		return
	}

	valid = true
	return
}
