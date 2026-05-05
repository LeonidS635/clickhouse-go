package types

// Field Types
const (
	FieldTypeIDUnknown uint8 = iota

	FieldTypeIDBool // bool

	FieldTypeIDInt   // int
	FieldTypeIDInt8  // int8
	FieldTypeIDInt16 // int16
	FieldTypeIDInt32 // int32
	FieldTypeIDInt64 // int64

	FieldTypeIDUInt8  // uint8
	FieldTypeIDUInt16 // uint16
	FieldTypeIDUInt32 // uint32
	FieldTypeIDUInt64 // uint64

	FieldTypeIDFloat32 // float32
	FieldTypeIDFloat64 // float64

	FieldTypeIDDecimal // decimal.Decimal
	FieldTypeIDBigInt  // big.Int

	FieldTypeIDUUID // uuid.UUID

	FieldTypeIDNetIP     // net.IP
	FieldTypeIDNetIPAddr // netip.Addr
	FieldTypeIDBytes16   // [16]byte
	FieldTypeIDProtoIPV6 // proto.IPv6

	FieldTypeIDTime     // time.Time
	FieldTypeIDDuration // time.Duration

	FieldTypeIDString // string

	FieldTypeIDSQLNullBool    // sql.NullBool
	FieldTypeIDSQLNullInt16   // sql.NullInt16
	FieldTypeIDSQLNullInt32   // sql.NullInt32
	FieldTypeIDSQLNullInt64   // sql.NullInt64
	FieldTypeIDSQLNullFloat64 // sql.NullFloat64
	FieldTypeIDSQLNullTime    // sql.NullTime
	FieldTypeIDSQLNullString  // sql.NullString

	FieldTypeIDPoint           // orb.Point
	FieldTypeIDRing            // orb.Ring
	FieldTypeIDPolygon         // orb.Polygon
	FieldTypeIDMultiPolygon    // orb.MultiPolygon
	FieldTypeIDLineString      // orb.LineString
	FieldTypeIDMultiLineString // orb.MultiLineString

	FieldTypeIDJSONRawMessage    // json.RawMessage
	FieldTypeIDBinaryUnmarshaler // encoding.BinaryUnmarshaler
	FieldTypeIDBinaryMarshaler   // encoding.BinaryMarshaler
	FieldTypeIDStringer          // fmt.Stringer

	FieldTypeIDDynamic // chcol.Dynamic
	FieldTypeIDVariant // chcol.Variant

	FieldTypeIDSliceBool       // []bool
	FieldTypeIDSliceByte       // []byte
	FieldTypeIDSliceInt8       // []int8
	FieldTypeIDSliceInt16      // []int16
	FieldTypeIDSliceInt32      // []int32
	FieldTypeIDSliceInt64      // []int64
	FieldTypeIDSliceUInt8      // []uint8
	FieldTypeIDSliceUInt16     // []uint16
	FieldTypeIDSliceUInt32     // []uint32
	FieldTypeIDSliceUInt64     // []uint64
	FieldTypeIDSliceFloat32    // []float32
	FieldTypeIDSliceFloat64    // []float64
	FieldTypeIDSliceDecimal    // []decimal.Decimal
	FieldTypeIDSliceBigInt     // []*big.Int
	FieldTypeIDSliceUUID       // []uuid.UUID
	FieldTypeIDSliceNetIP      // []net.IP
	FieldTypeIDSliceNetIPAddr  // []netip.Addr
	FieldTypeIDSliceTime       // []time.Time
	FieldTypeIDSliceDuration   // []time.Duration
	FieldTypeIDSliceString     // []string
	FieldTypeIDSliceByteSlices // [][]byte

	FieldTypeIDSQLScanner // sql.Scanner
	FieldTypeIDSQLValuer  // driver.Valuer

	FieldTypeIDAny // any
)
