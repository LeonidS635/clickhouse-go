package column

import (
	"net"
	"net/netip"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type IPv6 = Column[net.IP, proto.IPv6]

func initIPv6Column(name string, t Type) (*IPv6, error) {
	typedCol := getIPv6TypedColumn()
	return &IPv6{name: name, type_: t, typedColumn: typedCol}, nil
}

// IPv6
func getIPv6TypedColumn() typedColumn[net.IP, proto.IPv6] {
	return typedColumn[net.IP, proto.IPv6]{
		col: &proto.ColIPv6{},
		hooks: []hooks.Hook[proto.IPv6]{
			hooks.DefaultHook(types.FieldTypeIDNetIP, ipV6NetIPRowFn, ipV6NetIPAppendFn),
			hooks.DefaultHook(types.FieldTypeIDString, ipV6StringRowFn, ipV6StringAppendFn),
			hooks.DefaultHook(types.FieldTypeIDNetIPAddr, ipV6NetipAddrRowFn, ipV6NetipAddrAppendFn),
			hooks.DefaultHook(types.FieldTypeIDSliceByte, ipV6BytesSliceRowFn, ipV6BytesSliceAppendFn),
			hooks.DefaultHook(types.FieldTypeIDBytes16, ipV6BytesArrayRowFn, ipV6BytesArrayAppendFn),
			hooks.DefaultHook(types.FieldTypeIDProtoIPV6, ipV6ProtoIPV6RowFn, ipV6ProtoIPV6AppendFn),
		},
		rowFn: ipV6NetIPRowFn,
	}
}

// ==== IPv6 row fn ===================

func ipV6NetIPRowFn(col proto.ColumnOf[proto.IPv6], i int) net.IP {
	src := col.Row(i)
	return src[:]
}

func ipV6StringRowFn(col proto.ColumnOf[proto.IPv6], i int) string {
	return ipV6NetIPRowFn(col, i).String()
}

func ipV6NetipAddrRowFn(col proto.ColumnOf[proto.IPv6], i int) netip.Addr {
	return col.Row(i).ToIP()
}

func ipV6BytesSliceRowFn(col proto.ColumnOf[proto.IPv6], i int) []byte {
	return ipV6NetIPRowFn(col, i)
}

func ipV6BytesArrayRowFn(col proto.ColumnOf[proto.IPv6], i int) [16]byte {
	return col.Row(i)
}

func ipV6ProtoIPV6RowFn(col proto.ColumnOf[proto.IPv6], i int) proto.IPv6 {
	return col.Row(i)
}

// ==== IPv6 append fn ================

func netIPToNetIPAddrV6(ip net.IP) netip.Addr {
	if ip == nil {
		return netip.AddrFrom16([16]byte{})
	}
	if len(ip) == 4 {
		ip = ip.To16()
	}
	return netip.AddrFrom16([16]byte{ip[0], ip[1], ip[2], ip[3], ip[4], ip[5], ip[6], ip[7], ip[8], ip[9], ip[10], ip[11], ip[12], ip[13], ip[14], ip[15]})
}

func strToIPV6(strIp string) (netip.Addr, error) {
	ip, err := netip.ParseAddr(strIp)
	if err != nil {
		return netip.Addr{}, err
	}
	return ip, nil
}

func appendV6IPs(col proto.ColumnOf[proto.IPv6], ips []netip.Addr) {
	for i := range ips {
		col.Append(proto.ToIPv6(ips[i]))
	}
}

func ipV6NetIPAppendFn(col proto.ColumnOf[proto.IPv6], values ...net.IP) error {
	ips := make([]netip.Addr, len(values))
	for i := range values {
		ips[i] = netIPToNetIPAddrV6(values[i])
	}
	appendV6IPs(col, ips)

	return nil
}

func ipV6StringAppendFn(col proto.ColumnOf[proto.IPv6], values ...string) error {
	ips := make([]netip.Addr, len(values))
	for i := range values {
		ip, err := strToIPV6(values[i])
		if err != nil {
			return &ColumnConverterError{
				Op:   "Append",
				To:   "IPv6",
				Hint: "invalid IP format",
			}
		}
		ips[i] = ip
	}
	appendV6IPs(col, ips)

	return nil
}

func ipV6NetipAddrAppendFn(col proto.ColumnOf[proto.IPv6], values ...netip.Addr) error {
	appendV6IPs(col, values)
	return nil
}

func ipV6BytesSliceAppendFn(col proto.ColumnOf[proto.IPv6], values ...[]byte) error {
	ips := make([]netip.Addr, len(values))
	for i := range values {
		ips[i] = netIPToNetIPAddrV6(values[i])
	}
	appendV6IPs(col, ips)

	return nil
}

func ipV6BytesArrayAppendFn(col proto.ColumnOf[proto.IPv6], values ...[16]byte) error {
	for i := range values {
		col.Append(values[i])
	}
	return nil
}

func ipV6ProtoIPV6AppendFn(col proto.ColumnOf[proto.IPv6], values ...proto.IPv6) error {
	col.AppendArr(values)
	return nil
}
