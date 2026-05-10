package column

import (
	"net"
	"net/netip"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column/hooks"
)

type IPv6 = TypedColumn[net.IP, proto.IPv6]

// IPv6
func initIPv6Column(name string, t Type) (*IPv6, error) {
	return &IPv6{
		name:   name,
		chType: t,
		col:    &proto.ColIPv6{},
		scanHooks: []hooks.ScanHook[proto.IPv6]{
			hooks.DefaultScanHook[net.IP](ipV6NetIPRowFn),
			hooks.DefaultScanHook[string](ipV6StringRowFn),
			hooks.DefaultScanHook[netip.Addr](ipV6NetipAddrRowFn),
			hooks.DefaultScanHook[[]byte](ipV6BytesSliceRowFn),
			hooks.DefaultScanHook[[16]byte](ipV6BytesArrayRowFn),
			hooks.DefaultScanHook[proto.IPv6](ipV6ProtoIPV6RowFn),
			hooks.SQLScanHook[net.IP, proto.IPv6](ipV6NetIPRowFn),
		},
		appendHooks: []hooks.AppendHook[proto.IPv6]{
			hooks.DefaultAppendHook[net.IP](ipV6NetIPAppendFn),
			hooks.DefaultAppendHook[string](ipV6StringAppendFn),
			hooks.DefaultAppendHook[netip.Addr](ipV6NetipAddrAppendFn),
			hooks.DefaultAppendHook[[]byte](ipV6BytesSliceAppendFn),
			hooks.DefaultAppendHook[[16]byte](ipV6BytesArrayAppendFn),
			hooks.DefaultAppendHook[proto.IPv6](hooks.DefaultAppendFn),
		},
		appendRowHooks: []hooks.AppendRowHook[proto.IPv6]{
			hooks.DefaultAppendRowHook[net.IP](ipV6NetIPAppendRowFn),
			hooks.DefaultAppendRowHook[string](ipV6StringAppendRowFn),
			hooks.DefaultAppendRowHook[netip.Addr](ipV6NetipAddrAppendRowFn),
			hooks.DefaultAppendRowHook[[]byte](ipV6BytesSliceAppendRowFn),
			hooks.DefaultAppendRowHook[[16]byte](ipV6BytesArrayAppendRowFn),
			hooks.DefaultAppendRowHook[proto.IPv6](hooks.DefaultAppendRowFn),
		},
	}, nil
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

func ipV6NetIPAppendRowFn(col proto.ColumnOf[proto.IPv6], value net.IP) error {
	col.Append(proto.ToIPv6(netIPToNetIPAddrV6(value)))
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

func ipV6StringAppendRowFn(col proto.ColumnOf[proto.IPv6], value string) error {
	ip, err := strToIPV6(value)
	if err != nil {
		return &ColumnConverterError{
			Op:   "Append",
			To:   "IPv6",
			Hint: "invalid IP format",
		}
	}
	col.Append(proto.ToIPv6(ip))
	return nil
}

func ipV6NetipAddrAppendFn(col proto.ColumnOf[proto.IPv6], values ...netip.Addr) error {
	appendV6IPs(col, values)
	return nil
}

func ipV6NetipAddrAppendRowFn(col proto.ColumnOf[proto.IPv6], value netip.Addr) error {
	col.Append(proto.ToIPv6(value))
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

func ipV6BytesSliceAppendRowFn(col proto.ColumnOf[proto.IPv6], value []byte) error {
	col.Append(proto.ToIPv6(netIPToNetIPAddrV6(value)))
	return nil
}

func ipV6BytesArrayAppendFn(col proto.ColumnOf[proto.IPv6], values ...[16]byte) error {
	for i := range values {
		col.Append(values[i])
	}
	return nil
}

func ipV6BytesArrayAppendRowFn(col proto.ColumnOf[proto.IPv6], value [16]byte) error {
	col.Append(value)
	return nil
}
