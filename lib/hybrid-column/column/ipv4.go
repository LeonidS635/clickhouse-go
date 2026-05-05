package column

import (
	"encoding/binary"
	"net"
	"net/netip"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type IPv4 = Column[net.IP, proto.IPv4]

func initIPv4Column(name string, t Type) (*IPv4, error) {
	typedCol := getIPv4TypedColumn()
	return &IPv4{name: name, type_: t, typedColumn: typedCol}, nil
}

// IPv4
func getIPv4TypedColumn() typedColumn[net.IP, proto.IPv4] {
	return typedColumn[net.IP, proto.IPv4]{
		col: &proto.ColIPv4{},
		hooks: []hooks.Hook[proto.IPv4]{
			hooks.DefaultHook(types.FieldTypeIDNetIP, ipV4NetIPRowFn, ipV4NetIPAppendFn),
			hooks.DefaultHook(types.FieldTypeIDString, ipV4StringRowFn, ipV4StringAppendFn),
			hooks.DefaultHook(types.FieldTypeIDNetIPAddr, ipV4NetipAddrRowFn, ipV4NetipAddrAppendFn),
			hooks.DefaultHook(types.FieldTypeIDUInt32, ipV4Uint32RowFn, ipV4Uint32AppendFn),
		},
		rowFn: ipV4NetIPRowFn,
	}
}

// ==== IPv4 row fn ===================

func ipV4NetIPRowFn(col proto.ColumnOf[proto.IPv4], i int) net.IP {
	src := col.Row(i).ToIP()
	ip := src.As4()
	return net.IPv4(ip[0], ip[1], ip[2], ip[3]).To4()
}

func ipV4StringRowFn(col proto.ColumnOf[proto.IPv4], i int) string {
	return ipV4NetIPRowFn(col, i).String()
}

func ipV4NetipAddrRowFn(col proto.ColumnOf[proto.IPv4], i int) netip.Addr {
	return col.Row(i).ToIP()
}

func ipV4Uint32RowFn(col proto.ColumnOf[proto.IPv4], i int) uint32 {
	ipV4 := ipV4NetIPRowFn(col, i)
	// ipV4 will be never be nil because we get the row value from proto.ColIPv4 and convert it to a valid v4 net.IP
	return binary.BigEndian.Uint32(ipV4[:])
}

// ==== IPv4 append fn ================

func netIPToNetIPAddrV4(ip net.IP) netip.Addr {
	switch len(ip) {
	case 4:
		return netip.AddrFrom4([4]byte{ip[0], ip[1], ip[2], ip[3]})
	case 16:
		return netip.AddrFrom4([4]byte{ip[12], ip[13], ip[14], ip[15]})
	}
	return netip.AddrFrom4([4]byte{})
}

func strToIPV4(strIp string) (netip.Addr, error) {
	ip, err := netip.ParseAddr(strIp)
	if err != nil {
		return netip.Addr{}, &ColumnConverterError{
			Op:   "Append",
			To:   "IPv4",
			Hint: "invalid IP format",
		}
	}
	return ip, nil
}

func appendV4IPs(col proto.ColumnOf[proto.IPv4], ips []netip.Addr) {
	for i := range ips {
		col.Append(proto.ToIPv4(ips[i]))
	}
}

func ipV4NetIPAppendFn(col proto.ColumnOf[proto.IPv4], values ...net.IP) error {
	ips := make([]netip.Addr, len(values))
	for i := range values {
		ips[i] = netIPToNetIPAddrV4(values[i])
	}
	appendV4IPs(col, ips)

	return nil
}

func ipV4StringAppendFn(col proto.ColumnOf[proto.IPv4], values ...string) error {
	ips := make([]netip.Addr, len(values))
	for i := range values {
		ip, err := strToIPV4(values[i])
		if err != nil {
			return err
		}
		ips[i] = ip
	}
	appendV4IPs(col, ips)

	return nil
}

func ipV4NetipAddrAppendFn(col proto.ColumnOf[proto.IPv4], values ...netip.Addr) error {
	appendV4IPs(col, values)
	return nil
}

func ipV4Uint32AppendFn(col proto.ColumnOf[proto.IPv4], values ...uint32) error {
	for _, v := range values {
		col.Append(proto.IPv4(v))
	}
	return nil
}
