package column

import (
	"encoding/binary"
	"net"
	"net/netip"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/column/hooks"
	"github.com/ClickHouse/clickhouse-go/v2/lib/hybrid-column/types"
)

type IPv4 = TypedColumn[net.IP, proto.IPv4]

// IPv4
func initIPv4Column(name string, t Type) (*IPv4, error) {
	return &IPv4{
		name:   name,
		chType: t,
		col:    &proto.ColIPv4{},
		scanHooks: []hooks.ScanHook[proto.IPv4]{
			hooks.DefaultScanHook[net.IP](ipV4NetIPRowFn),
			hooks.DefaultScanHook[string](ipV4StringRowFn),
			hooks.DefaultScanHook[netip.Addr](ipV4NetipAddrRowFn),
			hooks.DefaultScanHook[uint32](ipV4Uint32RowFn),
			hooks.SQLScanHook[net.IP, proto.IPv4](ipV4NetIPRowFn),
		},
		appendHooks: []hooks.AppendHook[proto.IPv4]{
			hooks.DefaultAppendHook[net.IP](ipV4NetIPAppendFn),
			hooks.DefaultAppendHook[string](ipV4StringAppendFn),
			hooks.DefaultAppendHook[netip.Addr](ipV4NetipAddrAppendFn),
			hooks.DefaultAppendHook[uint32](ipV4Uint32AppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[proto.IPv4]{
			hooks.DefaultAppendRowHook[net.IP](ipV4NetIPAppendRowFn),
			hooks.DefaultAppendRowHook[string](ipV4StringAppendRowFn),
			hooks.DefaultAppendRowHook[netip.Addr](ipV4NetipAddrAppendRowFn),
			hooks.DefaultAppendRowHook[uint32](ipV4Uint32AppendRowFn),
		},
		// typed
		typedScanHooks: []hooks.TypedScanHook[proto.IPv4]{
			hooks.DefaultTypedScanHook[net.IP](types.FieldTypeIDNetIP, ipV4NetIPRowFn),
			hooks.DefaultTypedScanHook[string](types.FieldTypeIDString, ipV4StringRowFn),
			hooks.DefaultTypedScanHook[netip.Addr](types.FieldTypeIDNetIPAddr, ipV4NetipAddrRowFn),
			hooks.DefaultTypedScanHook[uint32](types.FieldTypeIDUInt32, ipV4Uint32RowFn),
			hooks.SQLTypedScanHook[net.IP, proto.IPv4](types.FieldTypeIDNetIP, ipV4NetIPRowFn),
		},
		typedAppendRowHooks: []hooks.TypedAppendRowHook[proto.IPv4]{
			hooks.DefaultTypedAppendRowHook[net.IP](types.FieldTypeIDNetIP, ipV4NetIPAppendRowFn),
			hooks.DefaultTypedAppendRowHook[string](types.FieldTypeIDString, ipV4StringAppendRowFn),
			hooks.DefaultTypedAppendRowHook[netip.Addr](types.FieldTypeIDNetIPAddr, ipV4NetipAddrAppendRowFn),
			hooks.DefaultTypedAppendRowHook[uint32](types.FieldTypeIDUInt32, ipV4Uint32AppendRowFn),
		},
	}, nil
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

func ipV4NetIPAppendRowFn(col proto.ColumnOf[proto.IPv4], value net.IP) error {
	col.Append(proto.ToIPv4(netIPToNetIPAddrV4(value)))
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

func ipV4StringAppendRowFn(col proto.ColumnOf[proto.IPv4], value string) error {
	ip, err := strToIPV4(value)
	if err != nil {
		return err
	}
	col.Append(proto.ToIPv4(ip))
	return nil
}

func ipV4NetipAddrAppendFn(col proto.ColumnOf[proto.IPv4], values ...netip.Addr) error {
	appendV4IPs(col, values)
	return nil
}

func ipV4NetipAddrAppendRowFn(col proto.ColumnOf[proto.IPv4], value netip.Addr) error {
	col.Append(proto.ToIPv4(value))
	return nil
}

func ipV4Uint32AppendFn(col proto.ColumnOf[proto.IPv4], values ...uint32) error {
	for _, v := range values {
		col.Append(proto.IPv4(v))
	}
	return nil
}

func ipV4Uint32AppendRowFn(col proto.ColumnOf[proto.IPv4], value uint32) error {
	col.Append(proto.IPv4(value))
	return nil
}
