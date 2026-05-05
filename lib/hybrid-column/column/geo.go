package column

import (
	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"

	"github.com/paulmach/orb"
)

type (
	Ring            = Column[orb.Ring, orb.Ring]
	Polygon         = Column[orb.Polygon, orb.Polygon]
	MultiPolygon    = Column[orb.MultiPolygon, orb.MultiPolygon]
	LineString      = Column[orb.LineString, orb.LineString]
	MultiLineString = Column[orb.MultiLineString, orb.MultiLineString]
)

func initRingColumn(name string, t Type) (*Ring, error) {
	typedCol := getRingTypedColumn()
	return &Ring{name: name, type_: t, typedColumn: typedCol}, nil
}

func initPolygonColumn(name string, t Type) (*Polygon, error) {
	typedCol := getPolygonTypedColumn()
	return &Polygon{name: name, type_: t, typedColumn: typedCol}, nil
}

func initMultiPolygonColumn(name string, t Type) (*MultiPolygon, error) {
	typedCol := getMultiPolygonTypedColumn()
	return &MultiPolygon{name: name, type_: t, typedColumn: typedCol}, nil
}

func initLineStringColumn(name string, t Type) (*LineString, error) {
	typedCol := getLineStringTypedColumn()
	return &LineString{name: name, type_: t, typedColumn: typedCol}, nil
}

func initMultiLineStringColumn(name string, t Type) (*MultiLineString, error) {
	typedCol := getMultiLineStringTypedColumn()
	return &MultiLineString{name: name, type_: t, typedColumn: typedCol}, nil
}

// ==== Geo column utils =================

type geoType interface {
	orb.Point | orb.Ring | orb.Polygon | orb.LineString | orb.MultiLineString
}

// orb.Point wrapper to implement proto.ColumnOf[orb.Point] interface for geo types
type protoColPointWrapper struct {
	*proto.ColPoint
}

func (w *protoColPointWrapper) Row(i int) orb.Point {
	p := w.ColPoint.Row(i)
	return orb.Point{p.X, p.Y}
}

func (w *protoColPointWrapper) Append(value orb.Point) {
	w.ColPoint.Append(proto.Point{X: value.Lon(), Y: value.Lat()})
}

func (w *protoColPointWrapper) AppendArr(values []orb.Point) {
	points := make([]proto.Point, len(values))
	for i, v := range values {
		points[i] = proto.Point{X: v.Lon(), Y: v.Lat()}
	}
	w.ColPoint.AppendArr(points)
}

// orb.Ring, orb.Polygon, orb.MultiPolygon, orb.LineString, orb.MultiLineString wrapper to implement proto.ColumnOf interface for geo types
type protoColGeoWrapper[V ~[]C, C geoType] struct {
	*proto.ColArr[C]
}

func (w *protoColGeoWrapper[V, C]) Row(i int) V {
	value := w.ColArr.Row(i)
	if value == nil {
		// If value is nil, return zero value.
		return V{}
	}
	return value
}

func (w *protoColGeoWrapper[V, C]) Append(value V) {
	if value == nil {
		// If value is nil, append zero value.
		// Value here is nil if and only if it comes as zero value from Append(Row) hook, so we need to append correct zero value.
		value = V{}
	}
	w.ColArr.Append([]C(value))
}

func (w *protoColGeoWrapper[V, C]) AppendArr(values []V) {
	baseValues := make([][]C, len(values))
	for i := range values {
		baseValues[i] = []C(values[i])
	}
	w.ColArr.AppendArr(baseValues)
}

// Ring
func getRingTypedColumn() typedColumn[orb.Ring, orb.Ring] {
	return typedColumn[orb.Ring, orb.Ring]{
		col: &protoColGeoWrapper[orb.Ring, orb.Point]{
			// Ring
			ColArr: &proto.ColArr[orb.Point]{
				Data: &protoColPointWrapper{
					// Point
					ColPoint: &proto.ColPoint{},
				},
			},
		},
		hooks: []hooks.Hook[orb.Ring]{
			hooks.DefaultHook[orb.Ring](types.FieldTypeIDRing, hooks.DefaultRowFn, hooks.DefaultAppendFn),
		},
		rowFn: hooks.DefaultRowFn[orb.Ring],
	}
}

// Polygon
func getPolygonTypedColumn() typedColumn[orb.Polygon, orb.Polygon] {
	return typedColumn[orb.Polygon, orb.Polygon]{
		col: &protoColGeoWrapper[orb.Polygon, orb.Ring]{
			// Polygon
			ColArr: &proto.ColArr[orb.Ring]{
				Data: &protoColGeoWrapper[orb.Ring, orb.Point]{
					// Ring
					ColArr: &proto.ColArr[orb.Point]{
						Data: &protoColPointWrapper{
							// Point
							ColPoint: &proto.ColPoint{},
						},
					},
				},
			},
		},
		hooks: []hooks.Hook[orb.Polygon]{
			hooks.DefaultHook[orb.Polygon](types.FieldTypeIDPolygon, hooks.DefaultRowFn, hooks.DefaultAppendFn),
		},
		rowFn: hooks.DefaultRowFn[orb.Polygon],
	}
}

// MultiPolygon
func getMultiPolygonTypedColumn() typedColumn[orb.MultiPolygon, orb.MultiPolygon] {
	return typedColumn[orb.MultiPolygon, orb.MultiPolygon]{
		col: &protoColGeoWrapper[orb.MultiPolygon, orb.Polygon]{
			// MultiPolygon
			ColArr: &proto.ColArr[orb.Polygon]{
				Data: &protoColGeoWrapper[orb.Polygon, orb.Ring]{
					// Polygon
					ColArr: &proto.ColArr[orb.Ring]{
						Data: &protoColGeoWrapper[orb.Ring, orb.Point]{
							// Ring
							ColArr: &proto.ColArr[orb.Point]{
								Data: &protoColPointWrapper{
									// Point
									ColPoint: &proto.ColPoint{},
								},
							},
						},
					},
				},
			}},
		hooks: []hooks.Hook[orb.MultiPolygon]{
			hooks.DefaultHook[orb.MultiPolygon](types.FieldTypeIDMultiPolygon, hooks.DefaultRowFn, hooks.DefaultAppendFn),
		},
		rowFn: hooks.DefaultRowFn[orb.MultiPolygon],
	}
}

// LineString
func getLineStringTypedColumn() typedColumn[orb.LineString, orb.LineString] {
	return typedColumn[orb.LineString, orb.LineString]{
		col: &protoColGeoWrapper[orb.LineString, orb.Point]{
			// LineString
			ColArr: &proto.ColArr[orb.Point]{
				Data: &protoColPointWrapper{
					// Point
					ColPoint: &proto.ColPoint{},
				},
			},
		},
		hooks: []hooks.Hook[orb.LineString]{
			hooks.DefaultHook[orb.LineString](types.FieldTypeIDLineString, hooks.DefaultRowFn, hooks.DefaultAppendFn),
		},
		rowFn: hooks.DefaultRowFn[orb.LineString],
	}
}

// MultiLineString
func getMultiLineStringTypedColumn() typedColumn[orb.MultiLineString, orb.MultiLineString] {
	return typedColumn[orb.MultiLineString, orb.MultiLineString]{
		col: &protoColGeoWrapper[orb.MultiLineString, orb.LineString]{
			// MultiLineString
			ColArr: &proto.ColArr[orb.LineString]{
				Data: &protoColGeoWrapper[orb.LineString, orb.Point]{
					// LineString
					ColArr: &proto.ColArr[orb.Point]{
						Data: &protoColPointWrapper{
							// Point
							ColPoint: &proto.ColPoint{},
						},
					},
				},
			},
		},
		hooks: []hooks.Hook[orb.MultiLineString]{
			hooks.DefaultHook[orb.MultiLineString](types.FieldTypeIDMultiLineString, hooks.DefaultRowFn, hooks.DefaultAppendFn),
		},
		rowFn: hooks.DefaultRowFn[orb.MultiLineString],
	}
}
