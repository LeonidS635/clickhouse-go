package column

import (
	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"

	"github.com/paulmach/orb"
)

type Point = Column[orb.Point, proto.Point]

func initPointColumn(name string, t Type) (*Point, error) {
	typedCol := getPointTypeColumn()
	return &Point{name: name, type_: t, typedColumn: typedCol}, nil
}

// Point
func getPointTypeColumn() typedColumn[orb.Point, proto.Point] {
	return typedColumn[orb.Point, proto.Point]{
		col: &proto.ColPoint{},
		hooks: []hooks.Hook[proto.Point]{
			hooks.DefaultHook(types.FieldTypeIDPoint, pointRowFn, pointAppendFn),
		},
		rowFn: pointRowFn,
	}
}

// ==== Point row fn ==================

func pointRowFn(col proto.ColumnOf[proto.Point], row int) orb.Point {
	p := col.Row(row)
	return orb.Point{p.X, p.Y}
}

// ==== Point append fn ===============

func pointAppendFn(col proto.ColumnOf[proto.Point], values ...orb.Point) error {
	for _, v := range values {
		col.Append(proto.Point{X: v.Lon(), Y: v.Lat()})
	}
	return nil
}
