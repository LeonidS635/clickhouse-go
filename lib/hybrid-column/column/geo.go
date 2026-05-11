package column

import (
	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"

	"github.com/paulmach/orb"
)

type (
	Ring            = TypedColumn[orb.Ring, orb.Ring]
	Polygon         = TypedColumn[orb.Polygon, orb.Polygon]
	MultiPolygon    = TypedColumn[orb.MultiPolygon, orb.MultiPolygon]
	LineString      = TypedColumn[orb.LineString, orb.LineString]
	MultiLineString = TypedColumn[orb.MultiLineString, orb.MultiLineString]
)

// Ring
func initRingColumn(name string, t Type) (*Ring, error) {
	return &Ring{
		name:   name,
		chType: t,
		col: &protoColGeoWrapper[orb.Ring, orb.Point]{
			// Ring
			ColArr: &proto.ColArr[orb.Point]{
				Data: &protoColPointWrapper{
					// Point
					ColPoint: &proto.ColPoint{},
				},
			},
		},
		scanHooks: []hooks.ScanHook[orb.Ring]{
			hooks.DefaultScanHook[orb.Ring](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[orb.Ring]{
			hooks.DefaultAppendHook[orb.Ring](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[orb.Ring]{
			hooks.DefaultAppendRowHook[orb.Ring](hooks.DefaultAppendRowFn),
		},
		// typed
		typedScanHooks: []hooks.TypedScanHook[orb.Ring]{
			hooks.DefaultTypedScanHook[orb.Ring](types.FieldTypeIDRing, hooks.DefaultRowFn),
		},
		typedAppendRowHooks: []hooks.TypedAppendRowHook[orb.Ring]{
			hooks.DefaultTypedAppendRowHook[orb.Ring](types.FieldTypeIDRing, hooks.DefaultAppendRowFn),
		},
	}, nil
}

// Polygon
func initPolygonColumn(name string, t Type) (*Polygon, error) {
	return &Polygon{
		name:   name,
		chType: t,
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
		scanHooks: []hooks.ScanHook[orb.Polygon]{
			hooks.DefaultScanHook[orb.Polygon](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[orb.Polygon]{
			hooks.DefaultAppendHook[orb.Polygon](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[orb.Polygon]{
			hooks.DefaultAppendRowHook[orb.Polygon](hooks.DefaultAppendRowFn),
		},
		// typed
		typedScanHooks: []hooks.TypedScanHook[orb.Polygon]{
			hooks.DefaultTypedScanHook[orb.Polygon](types.FieldTypeIDPolygon, hooks.DefaultRowFn),
		},
		typedAppendRowHooks: []hooks.TypedAppendRowHook[orb.Polygon]{
			hooks.DefaultTypedAppendRowHook[orb.Polygon](types.FieldTypeIDPolygon, hooks.DefaultAppendRowFn),
		},
	}, nil
}

// MultiPolygon
func initMultiPolygonColumn(name string, t Type) (*MultiPolygon, error) {
	return &MultiPolygon{
		name:   name,
		chType: t,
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
		scanHooks: []hooks.ScanHook[orb.MultiPolygon]{
			hooks.DefaultScanHook[orb.MultiPolygon](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[orb.MultiPolygon]{
			hooks.DefaultAppendHook[orb.MultiPolygon](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[orb.MultiPolygon]{
			hooks.DefaultAppendRowHook[orb.MultiPolygon](hooks.DefaultAppendRowFn),
		},
		// typed
		typedScanHooks: []hooks.TypedScanHook[orb.MultiPolygon]{
			hooks.DefaultTypedScanHook[orb.MultiPolygon](types.FieldTypeIDMultiPolygon, hooks.DefaultRowFn),
		},
		typedAppendRowHooks: []hooks.TypedAppendRowHook[orb.MultiPolygon]{
			hooks.DefaultTypedAppendRowHook[orb.MultiPolygon](types.FieldTypeIDMultiPolygon, hooks.DefaultAppendRowFn),
		},
	}, nil
}

// LineString
func initLineStringColumn(name string, t Type) (*LineString, error) {
	return &LineString{
		name:   name,
		chType: t,
		col: &protoColGeoWrapper[orb.LineString, orb.Point]{
			// LineString
			ColArr: &proto.ColArr[orb.Point]{
				Data: &protoColPointWrapper{
					// Point
					ColPoint: &proto.ColPoint{},
				},
			},
		},
		scanHooks: []hooks.ScanHook[orb.LineString]{
			hooks.DefaultScanHook[orb.LineString](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[orb.LineString]{
			hooks.DefaultAppendHook[orb.LineString](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[orb.LineString]{
			hooks.DefaultAppendRowHook[orb.LineString](hooks.DefaultAppendRowFn),
		},
		// typed
		typedScanHooks: []hooks.TypedScanHook[orb.LineString]{
			hooks.DefaultTypedScanHook[orb.LineString](types.FieldTypeIDLineString, hooks.DefaultRowFn),
		},
		typedAppendRowHooks: []hooks.TypedAppendRowHook[orb.LineString]{
			hooks.DefaultTypedAppendRowHook[orb.LineString](types.FieldTypeIDLineString, hooks.DefaultAppendRowFn),
		},
	}, nil
}

// MultiLineString
func initMultiLineStringColumn(name string, t Type) (*MultiLineString, error) {
	return &MultiLineString{
		name:   name,
		chType: t,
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
		scanHooks: []hooks.ScanHook[orb.MultiLineString]{
			hooks.DefaultScanHook[orb.MultiLineString](hooks.DefaultRowFn),
		},
		appendHooks: []hooks.AppendHook[orb.MultiLineString]{
			hooks.DefaultAppendHook[orb.MultiLineString](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[orb.MultiLineString]{
			hooks.DefaultAppendRowHook[orb.MultiLineString](hooks.DefaultAppendRowFn),
		},
		// typed
		typedScanHooks: []hooks.TypedScanHook[orb.MultiLineString]{
			hooks.DefaultTypedScanHook[orb.MultiLineString](types.FieldTypeIDMultiLineString, hooks.DefaultRowFn),
		},
		typedAppendRowHooks: []hooks.TypedAppendRowHook[orb.MultiLineString]{
			hooks.DefaultTypedAppendRowHook[orb.MultiLineString](types.FieldTypeIDMultiLineString, hooks.DefaultAppendRowFn),
		},
	}, nil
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
