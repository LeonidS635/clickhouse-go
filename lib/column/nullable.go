package column

import (
	"database/sql"
	"database/sql/driver"
	"reflect"
	"time"

	"github.com/ClickHouse/ch-go/proto"
)

type Nullable struct {
	enabled bool

	*ColumnWrapper
	nullsCol proto.ColUInt8
}

func initNullableColumn(name string, t Type, sc *ServerContext) (*Nullable, error) {
	if baseCol, err := Type(t.params()).Column(name, sc); err == nil {
		return &Nullable{enabled: true, ColumnWrapper: &ColumnWrapper{name: name, type_: t, baseCol: baseCol}}, nil
	} else {
		return nil, err
	}
}

func (c *Nullable) Reset() {
	c.ColumnWrapper.Reset()
	c.nullsCol.Reset()
}

func (c *Nullable) Base() Interface {
	return c.ColumnWrapper.baseCol
}

func (c *Nullable) ScanType() reflect.Type {
	switch base := c.ColumnWrapper.ScanType(); {
	case base == nil:
		return reflect.TypeOf(nil)
	case base.Kind() == reflect.Ptr:
		return base
	default:
		return reflect.New(base).Type()
	}
}

func (c *Nullable) Rows() int {
	if !c.enabled {
		return c.ColumnWrapper.Rows()
	}
	return c.nullsCol.Rows()
}

func (c *Nullable) Row(i int, ptr bool) any {
	if c.enabled {
		if c.nullsCol.Row(i) == 1 {
			return nil
		}
	}
	return c.ColumnWrapper.Row(i, true)
}

func (c *Nullable) ScanRow(dest any, row int) error {
	if c.enabled {
		if c.nullsCol.Row(row) == 1 {
			switch v := dest.(type) {
			case **uint64:
				*v = nil
			case **int64:
				*v = nil
			case **uint32:
				*v = nil
			case **int32:
				*v = nil
			case **uint16:
				*v = nil
			case **int16:
				*v = nil
			case **uint8:
				*v = nil
			case **int8:
				*v = nil
			case **string:
				*v = nil
			case **float32:
				*v = nil
			case **float64:
				*v = nil
			case **time.Time:
				*v = nil
			}
			if scan, ok := dest.(sql.Scanner); ok {
				return scan.Scan(nil)
			}
			return nil
		}
	}
	return c.ColumnWrapper.ScanRow(dest, row)
}

func (c *Nullable) Append(v any) ([]uint8, error) {
	nulls, err := c.ColumnWrapper.Append(v)
	if err != nil {
		return nil, err
	}
	for i := range nulls {
		c.nullsCol.Append(nulls[i])
	}
	return nulls, nil
}

func (c *Nullable) AppendRow(v any) error {
	// Might receive double pointers like **String, because of how Nullable columns are read
	// Unpack because we can't write double pointers
	rv := reflect.ValueOf(v)
	if v != nil && rv.Kind() == reflect.Pointer && !rv.IsNil() && rv.Elem().Kind() == reflect.Pointer {
		v = rv.Elem().Interface()
		rv = reflect.ValueOf(v)
	}

	if v == nil || ((rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Map) && rv.IsNil()) {
		c.nullsCol.Append(1)
		// used to detect sql.Null* types
	} else if val, ok := v.(driver.Valuer); ok {
		val, err := val.Value()
		if err != nil {
			return err
		}
		if val == nil {
			c.nullsCol.Append(1)
		} else {
			c.nullsCol.Append(0)
		}
	} else {
		c.nullsCol.Append(0)
	}
	return c.ColumnWrapper.AppendRow(v)
}

func (c *Nullable) Decode(reader *proto.Reader, rows int) error {
	if c.enabled {
		if err := c.nullsCol.DecodeColumn(reader, rows); err != nil {
			return err
		}
	}
	if err := c.ColumnWrapper.Decode(reader, rows); err != nil {
		return err
	}
	return nil
}

func (c *Nullable) Encode(buffer *proto.Buffer) {
	if c.enabled {
		c.nullsCol.EncodeColumn(buffer)
	}
	c.ColumnWrapper.Encode(buffer)
}
