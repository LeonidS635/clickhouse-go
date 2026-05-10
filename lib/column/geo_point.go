package column

import (
	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column/hooks"

	"github.com/paulmach/orb"
)

type Point = TypedColumn[orb.Point, proto.Point]

func initPointColumn(name string, t Type) (*Point, error) {
	return &Point{
		name:   name,
		chType: t,
		col:    &proto.ColPoint{},
		scanHooks: []hooks.ScanHook[proto.Point]{
			hooks.DefaultScanHook[orb.Point](pointRowFn),
		},
		appendHooks: []hooks.AppendHook[proto.Point]{
			hooks.DefaultAppendHook[orb.Point](pointAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[proto.Point]{
			hooks.DefaultAppendRowHook[orb.Point](pointAppendRowFn),
		},
	}, nil
}

// ==== Point row fn ==================

func pointRowFn(col proto.ColumnOf[proto.Point], row int) orb.Point {
	p := col.Row(row)
	return orb.Point{p.X, p.Y}
}

// ==== Point append fn ===============

func pointAppendFn(col proto.ColumnOf[proto.Point], values ...orb.Point) error {
	points := make([]proto.Point, len(values))
	for i, v := range values {
		points[i] = proto.Point{X: v.Lon(), Y: v.Lat()}
	}
	col.AppendArr(points)
	return nil
}

func pointAppendRowFn(col proto.ColumnOf[proto.Point], value orb.Point) error {
	col.Append(proto.Point{X: value.Lon(), Y: value.Lat()})
	return nil
}
