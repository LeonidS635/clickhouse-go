package column

import (
	"fmt"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type QBit = TypedColumn[[]float32, []float32]

// QBit
func initQBitColumn(name string, t Type) (*QBit, error) {
	elementType, dimension, err := proto.ParseQBitType(proto.ColumnType(t))
	if err != nil {
		return nil, err
	}

	qbitCol, err := proto.NewColQBit(elementType, dimension)
	if err != nil {
		return nil, err
	}

	return &QBit{
		name:   name,
		chType: t,
		col:    &protoColQBitWrapper{ColQBit: qbitCol},
		scanHooks: []hooks.ScanHook[[]float32]{
			hooks.DefaultScanHook[[]float32](hooks.DefaultRowFn),
			hooks.DefaultScanHook[[]float64](qBitFloats64SliceRowFn),
			hooks.SQLScanHook[[]float32, []float32](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[[]float32]{
			hooks.DefaultAppendHook[[]float32](qBitFloats32SliceAppendFn(dimension)),
			hooks.DefaultAppendHook[[]float64](qBitFloats64SliceAppendFn(dimension)),
			func(col proto.ColumnOf[[]float32], values any) (bool, []uint8, error) {
				switch v := values.(type) {
				case [][]*float32:
					// Support nullable vectors
					nulls := make([]uint8, len(v))
					for i, vector := range v {
						if vector == nil {
							nulls[i] = 1
							// Append zero vector
							col.Append(make([]float32, dimension))
						} else {
							if len(vector) != dimension {
								return true, nil, fmt.Errorf("vector dimension mismatch: expected %d, got %d", dimension, len(vector))
							}

							// Dereference pointers
							derefVector := make([]float32, len(vector))
							for j, ptr := range vector {
								if ptr != nil {
									derefVector[j] = *ptr
								}
							}
							col.Append(derefVector)
						}
					}
					return true, nulls, nil
				default:
					return false, nil, nil
				}
			},
		},
		appendRowHooks: []hooks.AppendRowHook[[]float32]{
			hooks.DefaultAppendRowHook[[]float32](qBitFloats32SliceAppendRowFn(dimension)),
			hooks.DefaultAppendRowHook[[]float64](qBitFloats64SliceAppendRowFn(dimension)),
			func(col proto.ColumnOf[[]float32], value any) (bool, error) {
				switch v := value.(type) {
				case []*float32:
					if len(v) != dimension {
						return true, fmt.Errorf("vector dimension mismatch: expected %d, got %d", dimension, len(v))
					}

					// Vector with potentially nil elements
					vector := make([]float32, len(v))
					for i, ptr := range v {
						if ptr != nil {
							vector[i] = *ptr
						}
					}
					col.Append(vector)
					return true, nil
				case []*float64:
					if len(v) != dimension {
						return true, fmt.Errorf("vector dimension mismatch: expected %d, got %d", dimension, len(v))
					}

					// Vector with potentially nil elements
					vector := make([]float32, len(v))
					for i, ptr := range v {
						if ptr != nil {
							vector[i] = float32(*ptr)
						}
					}
					col.Append(vector)
					return true, nil
				default:
					return false, nil
				}
			},
		},
		// typed
		typedScanHooks: []hooks.TypedScanHook[[]float32]{
			hooks.DefaultTypedScanHook[[]float32](types.FieldTypeIDSliceFloat32, hooks.DefaultRowFn),
			hooks.DefaultTypedScanHook[[]float64](types.FieldTypeIDSliceFloat64, qBitFloats64SliceRowFn),
			hooks.SQLTypedScanHook[[]float32, []float32](types.FieldTypeIDSliceFloat32, hooks.DefaultRowFn),
		},
		typedAppendRowHooks: []hooks.TypedAppendRowHook[[]float32]{
			hooks.DefaultTypedAppendRowHook[[]float32](types.FieldTypeIDSliceFloat32, qBitFloats32SliceAppendRowFn(dimension)),
			hooks.DefaultTypedAppendRowHook[[]float64](types.FieldTypeIDSliceFloat64, qBitFloats64SliceAppendRowFn(dimension)),
		},
	}, nil
}

// ==== QBit column wrapper ===========

type protoColQBitWrapper struct {
	dimension int
	*proto.ColQBit
}

// Append method to implement proto.ColumnOf[[]float32] interface.
// The vector must be the same length as the column dimension.
//
// The proto.ColQBit.Append(vector) method will return error if and only if len(vector) != dimension.
// So let's check fot this in in the append hooks and ignore the error in Append method to implement the proto.ColumnOf[[]float32] interface.
func (c *protoColQBitWrapper) Append(vector []float32) {
	if vector == nil {
		// If vector is nil, append zero vector.
		// Vector here is nil if and only if it comes as zero value from Append(Row) hook, so we need to append zero vector of the correct dimension.
		vector = make([]float32, c.dimension)
	}
	_ = c.ColQBit.Append(vector)
}

// AppendArr method to implement proto.ColumnOf[[]float32] interface.
// All vectors must be the same length as the column dimension.
func (c *protoColQBitWrapper) AppendArr(vectors [][]float32) {
	for _, v := range vectors {
		_ = c.ColQBit.Append(v)
	}
}

// ==== QBit row fn ===================

func qBitFloats64SliceRowFn(col proto.ColumnOf[[]float32], row int) []float64 {
	vector := col.Row(row)

	values := make([]float64, len(vector))
	for i, v := range vector {
		values[i] = float64(v)
	}
	return values
}

// ==== QBit append fn ================

func qBitFloats32SliceAppendFn(dimension int) func(col proto.ColumnOf[[]float32], values ...[]float32) error {
	return func(col proto.ColumnOf[[]float32], values ...[]float32) error {
		vectors := make([][]float32, len(values))
		for i, vector := range values {
			if len(vector) != dimension {
				return fmt.Errorf("vector dimension mismatch: expected %d, got %d", dimension, len(vector))
			}
			vectors[i] = vector
		}
		col.AppendArr(vectors)
		return nil
	}
}

func qBitFloats32SliceAppendRowFn(dimension int) func(col proto.ColumnOf[[]float32], value []float32) error {
	return func(col proto.ColumnOf[[]float32], value []float32) error {
		if len(value) != dimension {
			return fmt.Errorf("vector dimension mismatch: expected %d, got %d", dimension, len(value))
		}
		col.Append(value)
		return nil
	}
}

func qBitFloats64SliceAppendFn(dimension int) func(col proto.ColumnOf[[]float32], values ...[]float64) error {
	return func(col proto.ColumnOf[[]float32], values ...[]float64) error {
		vectors := make([][]float32, len(values))
		for i, vector := range values {
			if len(vector) != dimension {
				return fmt.Errorf("vector dimension mismatch: expected %d, got %d", dimension, len(vector))
			}

			f32Vector := make([]float32, len(vector))
			for i, v := range vector {
				f32Vector[i] = float32(v)
			}
			vectors[i] = f32Vector
		}
		col.AppendArr(vectors)
		return nil
	}
}

func qBitFloats64SliceAppendRowFn(dimension int) func(col proto.ColumnOf[[]float32], value []float64) error {
	return func(col proto.ColumnOf[[]float32], value []float64) error {
		if len(value) != dimension {
			return fmt.Errorf("vector dimension mismatch: expected %d, got %d", dimension, len(value))
		}

		f32Vector := make([]float32, len(value))
		for i, v := range value {
			f32Vector[i] = float32(v)
		}
		col.Append(f32Vector)
		return nil
	}
}
