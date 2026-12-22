//go:build linux

package netstack

import (
	"bufio"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// DetectPhysicalUplink detects proxy TUNs (e.g. Mihomo / sing-box tun*) and locates
// the host's primary physical interface and default IPv4 gateway on Linux.
func DetectPhysicalUplink() PhysicalUplink {
	uplink := detectUnixPhysicalUplink()
	if ifName, gw := linuxPhysicalDefaultGateway(); gw != nil {
		if uplink.V4Gateway == nil {
			uplink.V4Gateway = gw
		}
		// If we discovered the physical interface that actually owns a default IPv4 route,
		// prefer it over an arbitrary secondary interface.
		if ifName != "" && !isVirtualAdapterName(ifName) {
			if iface, err := net.InterfaceByName(ifName); err == nil && iface.Flags&net.FlagUp != 0 {
				if addrs, err := iface.Addrs(); err == nil {
					for _, a := range addrs {
						if ipNet, ok := a.(*net.IPNet); ok && isUsablePhysicalIPv4(ipNet.IP) {
							uplink.V4IfIndex = uint32(iface.Index)
							uplink.V4IfName = iface.Name
							uplink.V4IP = append(net.IP(nil), ipNet.IP.To4()...)
							uplink.V4Gateway = gw
							break
						}
					}
				}
			}
		}
	}
	return uplink
}

// linuxPhysicalDefaultGateway parses /proc/net/route for the lowest-metric IPv4 default route
// on a non-virtual physical interface.
func linuxPhysicalDefaultGateway() (string, net.IP) {
	f, err := os.Open("/proc/net/route")
	if err != nil {
		return "", nil
	}
	defer f.Close()

	bestMetric := int(^uint(0) >> 1)
	var bestIf string
	var bestGW net.IP

	sc := bufio.NewScanner(f)
	first := true
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if first {
			first = false
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 8 {
			continue
		}
		ifName := fields[0]
		if isVirtualAdapterName(ifName) {
			continue
		}
		// Destination == 00000000 and Mask == 00000000 -> default route; Flag 0x2 = RTF_GATEWAY.
		if fields[1] != "00000000" || fields[7] != "00000000" {
			continue
		}
		flags, err := strconv.ParseUint(fields[3], 16, 32)
		if err != nil || flags&0x3 != 0x3 {
			continue
		}
		gwVal, err := strconv.ParseUint(fields[2], 16, 32)
		if err != nil {
			continue
		}
		var gwBytes [4]byte
		binary.NativeEndian.PutUint32(gwBytes[:], uint32(gwVal))
		gw := net.IPv4(gwBytes[0], gwBytes[1], gwBytes[2], gwBytes[3])
		if gw.IsUnspecified() {
			continue
		}
		metric, _ := strconv.Atoi(fields[6])
		if metric < bestMetric {
			bestMetric = metric
			bestIf = ifName
			bestGW = gw
		}
	}
	return bestIf, bestGW
}

// bindUDPSocketToInterfaceV4 pins an IPv4 UDP socket to ifIndex using Linux SO_BINDTODEVICE (0 clears).
func bindUDPSocketToInterfaceV4(conn *net.UDPConn, ifIndex uint32) error {
	if conn == nil {
		return errors.New("nil udp4 conn")
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	return bindRawConnToInterfaceV4(raw, ifIndex)
}

func bindRawConnToInterfaceV4(raw syscall.RawConn, ifIndex uint32) error {
	var ifName string
	if ifIndex != 0 {
		iface, err := net.InterfaceByIndex(int(ifIndex))
		if err != nil {
			return err
		}
		ifName = iface.Name
	}
	var setErr error
	if err := raw.Control(func(fd uintptr) {
		setErr = unix.SetsockoptString(int(fd), unix.SOL_SOCKET, unix.SO_BINDTODEVICE, ifName)
	}); err != nil {
		return err
	}
	return setErr
}

// bindUDPSocketToInterfaceV6 pins an IPv6 UDP socket to ifIndex using Linux SO_BINDTODEVICE (0 clears).
func bindUDPSocketToInterfaceV6(conn *net.UDPConn, ifIndex uint32) error {
	if conn == nil {
		return errors.New("nil udp6 conn")
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	return bindRawConnToInterfaceV4(raw, ifIndex)
}

func bindUDPSocketMulticastInterfaceV4(_ *net.UDPConn, _ uint32) error {
	// SO_BINDTODEVICE already covers multicast egress on Linux.
	return nil
}
