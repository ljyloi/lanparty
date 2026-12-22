package netstack

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	portMapDefaultLeaseSeconds uint32 = 3600
	portMapDiscoveryBudget            = 1400 * time.Millisecond
	portMapDescription                = "LANParty P2P"
	upnpMaxDescBytes                  = 256 * 1024
	upnpMaxCandidateLocations         = 4
	natPMPPort                        = 5351
)

// PortMapping represents an active router UDP port forwarding lease created via UPnP IGD or NAT-PMP.
type PortMapping struct {
	Protocol     string // "UPnP-IGD" or "NAT-PMP"
	InternalIP   net.IP
	InternalPort uint16
	ExternalIP   net.IP
	ExternalPort uint16
	LeaseSeconds uint32

	releaseOnce sync.Once
	renewFn     func(ctx context.Context) error
	releaseFn   func(ctx context.Context) error
}

// ExternalAddr returns the mapped public "ip:port" string, or empty if invalid.
func (m *PortMapping) ExternalAddr() string {
	if m == nil || m.ExternalIP == nil || m.ExternalPort == 0 {
		return ""
	}
	return net.JoinHostPort(m.ExternalIP.String(), strconv.Itoa(int(m.ExternalPort)))
}

// Renew refreshes the router port-forwarding lease before expiration.
func (m *PortMapping) Renew(ctx context.Context) error {
	if m == nil || m.renewFn == nil {
		return nil
	}
	return m.renewFn(ctx)
}

// Release deletes the router port mapping cleanly (idempotent).
func (m *PortMapping) Release(ctx context.Context) error {
	if m == nil || m.releaseFn == nil {
		return nil
	}
	var err error
	m.releaseOnce.Do(func() {
		err = m.releaseFn(ctx)
	})
	return err
}

// MapUDPPort attempts best-effort automatic router UDP port forwarding for localPort
// using UPnP IGD (v1/v2) and NAT-PMP (RFC 6886) concurrently within a short budget.
// It returns an error if the host has no RFC 1918 LAN IPv4 or the router does not support mapping.
func MapUDPPort(ctx context.Context, localPort uint16, uplink PhysicalUplink) (*PortMapping, error) {
	if localPort == 0 {
		return nil, errors.New("local port must be > 0")
	}

	localIP := resolveLocalLANIPv4(uplink)
	if localIP == nil {
		return nil, errors.New("no private LAN IPv4 address for router port mapping")
	}

	gatewayIP := uplink.V4Gateway.To4()
	if gatewayIP == nil || gatewayIP.IsUnspecified() {
		gatewayIP = inferSubnetGateway(localIP)
	}

	mapCtx, cancel := context.WithTimeout(ctx, portMapDiscoveryBudget)
	defer cancel()

	type mapOutcome struct {
		mapping *PortMapping
		err     error
	}
	resCh := make(chan mapOutcome, 2)

	// Branch 1: UPnP IGD (SSDP M-SEARCH + SOAP AddPortMapping).
	go func() {
		m, err := mapUDPPortUPnP(mapCtx, localIP, localPort, uplink)
		resCh <- mapOutcome{mapping: m, err: err}
	}()

	// Branch 2: NAT-PMP (RFC 6886 over UDP 5351 to gateway).
	go func() {
		if gatewayIP == nil {
			resCh <- mapOutcome{err: errors.New("no IPv4 gateway for NAT-PMP")}
			return
		}
		m, err := mapUDPPortNATPMP(mapCtx, gatewayIP, localIP, localPort, portMapDefaultLeaseSeconds, uplink)
		resCh <- mapOutcome{mapping: m, err: err}
	}()

	var (
		winner   *PortMapping
		firstErr error
	)
	for i := 0; i < 2; i++ {
		out := <-resCh
		if out.mapping != nil {
			if winner == nil {
				winner = out.mapping
				cancel() // Stop the slower protocol immediately.
			} else {
				// Both protocols succeeded concurrently; release the duplicate cleanly.
				go func(extra *PortMapping) {
					rCtx, rCancel := context.WithTimeout(context.Background(), time.Second)
					defer rCancel()
					_ = extra.Release(rCtx)
				}(out.mapping)
			}
		} else if firstErr == nil {
			firstErr = out.err
		}
	}
	if winner != nil {
		return winner, nil
	}
	if firstErr == nil {
		firstErr = errors.New("router port mapping unavailable")
	}
	return nil, firstErr
}

func resolveLocalLANIPv4(uplink PhysicalUplink) net.IP {
	if ip4 := uplink.V4IP.To4(); ip4 != nil && isUsableLANIPv4(ip4) {
		return append(net.IP(nil), ip4...)
	}
	if lan := DiscoverLANAddr(1); lan != "" {
		if host, _, err := net.SplitHostPort(lan); err == nil {
			if ip4 := net.ParseIP(host).To4(); ip4 != nil && isUsableLANIPv4(ip4) {
				return append(net.IP(nil), ip4...)
			}
		}
	}
	return nil
}

func inferSubnetGateway(localIP net.IP) net.IP {
	ip4 := localIP.To4()
	if ip4 == nil || !ip4.IsPrivate() {
		return nil
	}
	gw := net.IPv4(ip4[0], ip4[1], ip4[2], 1)
	if gw.Equal(ip4) {
		return nil
	}
	return gw
}

// --- NAT-PMP (RFC 6886) ---

func mapUDPPortNATPMP(ctx context.Context, gatewayIP, localIP net.IP, localPort uint16, leaseSec uint32, uplink PhysicalUplink) (*PortMapping, error) {
	gwAddr := &net.UDPAddr{IP: gatewayIP.To4(), Port: natPMPPort}
	if gwAddr.IP == nil {
		return nil, errors.New("invalid NAT-PMP gateway IP")
	}

	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	if uplink.V4ProxyTUN && uplink.V4IfIndex != 0 {
		_ = bindUDPSocketToInterfaceV4(conn, uplink.V4IfIndex)
		_ = bindUDPSocketMulticastInterfaceV4(conn, uplink.V4IfIndex)
	}

	extIP, err := natPMPExternalAddress(ctx, conn, gwAddr)
	if err != nil {
		return nil, err
	}
	if !IsPublicIPv4(extIP) {
		return nil, fmt.Errorf("NAT-PMP external IP %s is not public (CGNAT or double NAT)", extIP)
	}

	extPort, grantedLease, err := natPMPMapUDP(ctx, conn, gwAddr, localPort, localPort, leaseSec)
	if err != nil {
		return nil, err
	}

	gwCopy := append(net.IP(nil), gwAddr.IP...)
	return &PortMapping{
		Protocol:     "NAT-PMP",
		InternalIP:   append(net.IP(nil), localIP.To4()...),
		InternalPort: localPort,
		ExternalIP:   extIP,
		ExternalPort: extPort,
		LeaseSeconds: grantedLease,
		renewFn: func(rCtx context.Context) error {
			return natPMPRequestOnce(rCtx, gwCopy, localPort, extPort, leaseSec, uplink)
		},
		releaseFn: func(rCtx context.Context) error {
			return natPMPRequestOnce(rCtx, gwCopy, localPort, 0, 0, uplink)
		},
	}, nil
}

func natPMPRequestOnce(ctx context.Context, gwIP net.IP, intPort, extPort uint16, leaseSec uint32, uplink PhysicalUplink) error {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		return err
	}
	defer conn.Close()
	if uplink.V4ProxyTUN && uplink.V4IfIndex != 0 {
		_ = bindUDPSocketToInterfaceV4(conn, uplink.V4IfIndex)
		_ = bindUDPSocketMulticastInterfaceV4(conn, uplink.V4IfIndex)
	}
	_, _, err = natPMPMapUDP(ctx, conn, &net.UDPAddr{IP: gwIP, Port: natPMPPort}, intPort, extPort, leaseSec)
	return err
}

func natPMPExternalAddress(ctx context.Context, conn *net.UDPConn, gwAddr *net.UDPAddr) (net.IP, error) {
	req := []byte{0x00, 0x00} // Version 0, Op 0 (External Address)
	resp, err := natPMPRoundTrip(ctx, conn, gwAddr, req, 12, 0x80)
	if err != nil {
		return nil, err
	}
	extIP := net.IPv4(resp[8], resp[9], resp[10], resp[11])
	if extIP.IsUnspecified() {
		return nil, errors.New("NAT-PMP returned unspecified external IP")
	}
	return extIP, nil
}

func natPMPMapUDP(ctx context.Context, conn *net.UDPConn, gwAddr *net.UDPAddr, intPort, extPort uint16, leaseSec uint32) (uint16, uint32, error) {
	var req [12]byte
	req[0] = 0x00 // Version 0
	req[1] = 0x01 // Op 1 (Map UDP)
	binary.BigEndian.PutUint16(req[4:6], intPort)
	binary.BigEndian.PutUint16(req[6:8], extPort)
	binary.BigEndian.PutUint32(req[8:12], leaseSec)

	resp, err := natPMPRoundTrip(ctx, conn, gwAddr, req[:], 16, 0x81)
	if err != nil {
		return 0, 0, err
	}
	mappedIntPort := binary.BigEndian.Uint16(resp[8:10])
	if mappedIntPort != intPort {
		return 0, 0, fmt.Errorf("NAT-PMP internal port mismatch: got %d want %d", mappedIntPort, intPort)
	}
	mappedExtPort := binary.BigEndian.Uint16(resp[10:12])
	grantedLease := binary.BigEndian.Uint32(resp[12:16])
	if leaseSec > 0 && mappedExtPort == 0 {
		return 0, 0, errors.New("NAT-PMP returned external port 0")
	}
	return mappedExtPort, grantedLease, nil
}

func natPMPRoundTrip(ctx context.Context, conn *net.UDPConn, gwAddr *net.UDPAddr, req []byte, wantLen int, wantOp byte) ([]byte, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	reqCtx, cancel := context.WithTimeout(ctx, 450*time.Millisecond)
	defer cancel()
	deadline, _ := reqCtx.Deadline()
	_ = conn.SetDeadline(deadline)
	stop := context.AfterFunc(reqCtx, func() { _ = conn.SetDeadline(time.Now()) })
	defer stop()

	if _, err := conn.WriteToUDP(req, gwAddr); err != nil {
		return nil, err
	}
	var buf [64]byte
	for {
		n, src, err := conn.ReadFromUDP(buf[:])
		if err != nil {
			return nil, err
		}
		if !sameUDPAddr(src, gwAddr) || n < wantLen {
			continue
		}
		if buf[0] != 0x00 || buf[1] != wantOp {
			continue
		}
		resCode := binary.BigEndian.Uint16(buf[2:4])
		if resCode != 0 {
			return nil, fmt.Errorf("NAT-PMP error code %d", resCode)
		}
		out := make([]byte, n)
		copy(out, buf[:n])
		return out, nil
	}
}

// --- UPnP IGD (v1 / v2) ---

func mapUDPPortUPnP(ctx context.Context, localIP net.IP, localPort uint16, uplink PhysicalUplink) (*PortMapping, error) {
	locations, err := discoverUPnPIGDLocations(ctx, localIP, uplink)
	if err != nil {
		return nil, err
	}
	var lastErr error
	for _, loc := range locations {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		m, mErr := mapUDPPortUPnPAtLocation(ctx, loc, localIP, localPort, portMapDefaultLeaseSeconds, uplink, false)
		if mErr == nil {
			return m, nil
		}
		lastErr = mErr
	}
	if lastErr == nil {
		lastErr = errors.New("no usable UPnP IGD gateway found")
	}
	return nil, lastErr
}

func discoverUPnPIGDLocations(ctx context.Context, localIP net.IP, uplink PhysicalUplink) ([]string, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: localIP.To4(), Port: 0})
	if err != nil {
		conn, err = net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
		if err != nil {
			return nil, err
		}
	}
	defer conn.Close()

	if uplink.V4ProxyTUN && uplink.V4IfIndex != 0 {
		_ = bindUDPSocketToInterfaceV4(conn, uplink.V4IfIndex)
		_ = bindUDPSocketMulticastInterfaceV4(conn, uplink.V4IfIndex)
	}

	discCtx, cancel := context.WithTimeout(ctx, 550*time.Millisecond)
	defer cancel()
	deadline, _ := discCtx.Deadline()
	_ = conn.SetDeadline(deadline)
	stop := context.AfterFunc(discCtx, func() { _ = conn.SetDeadline(time.Now()) })
	defer stop()

	ssdpAddr := &net.UDPAddr{IP: net.IPv4(239, 255, 255, 250), Port: 1900}
	for _, st := range []string{
		"urn:schemas-upnp-org:device:InternetGatewayDevice:2",
		"urn:schemas-upnp-org:device:InternetGatewayDevice:1",
	} {
		msg := "M-SEARCH * HTTP/1.1\r\n" +
			"HOST: 239.255.255.250:1900\r\n" +
			"MAN: \"ssdp:discover\"\r\n" +
			"MX: 1\r\n" +
			"ST: " + st + "\r\n\r\n"
		_, _ = conn.WriteToUDP([]byte(msg), ssdpAddr)
	}

	var (
		igdLocs   []string
		otherLocs []string
		seen      = make(map[string]struct{}, upnpMaxCandidateLocations)
		shortened bool
		buf       [2048]byte
	)
	for len(seen) < upnpMaxCandidateLocations {
		n, _, err := conn.ReadFromUDP(buf[:])
		if err != nil {
			break
		}
		loc, isIGD := parseSSDPResponse(string(buf[:n]))
		if loc == "" || !isAllowedUPnPLocation(loc, false) {
			continue
		}
		if _, dup := seen[loc]; dup {
			continue
		}
		seen[loc] = struct{}{}
		if isIGD {
			igdLocs = append(igdLocs, loc)
			// Once an IGD responder replies, wait only briefly for any alternate IGD on the LAN.
			if !shortened {
				shortened = true
				quickDeadline := time.Now().Add(100 * time.Millisecond)
				if quickDeadline.Before(deadline) {
					_ = conn.SetDeadline(quickDeadline)
				}
			}
		} else {
			otherLocs = append(otherLocs, loc)
		}
	}

	out := append(igdLocs, otherLocs...)
	if len(out) == 0 {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("no UPnP SSDP response received")
	}
	return out, nil
}

func parseSSDPResponse(resp string) (location string, isIGD bool) {
	for _, line := range strings.Split(resp, "\n") {
		line = strings.TrimSpace(line)
		idx := strings.IndexByte(line, ':')
		if idx <= 0 {
			continue
		}
		key := strings.TrimSpace(line[:idx])
		val := strings.TrimSpace(line[idx+1:])
		switch {
		case strings.EqualFold(key, "LOCATION"):
			if location == "" {
				location = val
			}
		case strings.EqualFold(key, "ST"), strings.EqualFold(key, "USN"):
			low := strings.ToLower(val)
			if strings.Contains(low, "internetgatewaydevice") ||
				strings.Contains(low, "wanipconnection") ||
				strings.Contains(low, "wanpppconnection") {
				isIGD = true
			}
		}
	}
	return location, isIGD
}

func isAllowedUPnPLocation(rawURL string, allowLoopback bool) bool {
	u, err := url.Parse(rawURL)
	if err != nil || !strings.EqualFold(u.Scheme, "http") || u.Hostname() == "" {
		return false
	}
	ip := net.ParseIP(u.Hostname())
	if ip == nil {
		return false
	}
	ip4 := ip.To4()
	if ip4 == nil {
		return false
	}
	if allowLoopback && ip4.IsLoopback() {
		return true
	}
	// Strictly allow RFC 1918 private LAN IPs only (rejects public IPs and 169.254.x.x metadata endpoints).
	return ip4.IsPrivate()
}

type upnpRootDesc struct {
	URLBase string     `xml:"URLBase"`
	Device  upnpDevice `xml:"device"`
}

type upnpDevice struct {
	Services []upnpService `xml:"serviceList>service"`
	Devices  []upnpDevice  `xml:"deviceList>device"`
}

type upnpService struct {
	ServiceType string `xml:"serviceType"`
	ControlURL  string `xml:"controlURL"`
}

func findIGDControlService(d upnpDevice) (serviceType, controlURL string, ok bool) {
	for _, svc := range d.Services {
		switch strings.TrimSpace(svc.ServiceType) {
		case "urn:schemas-upnp-org:service:WANIPConnection:2",
			"urn:schemas-upnp-org:service:WANIPConnection:1",
			"urn:schemas-upnp-org:service:WANPPPConnection:1":
			if strings.TrimSpace(svc.ControlURL) != "" {
				return strings.TrimSpace(svc.ServiceType), strings.TrimSpace(svc.ControlURL), true
			}
		}
	}
	for _, sub := range d.Devices {
		if st, cu, found := findIGDControlService(sub); found {
			return st, cu, true
		}
	}
	return "", "", false
}

func newUPnPHTTPClient(uplink PhysicalUplink, allowLoopback bool) *http.Client {
	dialer := &net.Dialer{Timeout: 600 * time.Millisecond}
	if !allowLoopback && uplink.V4ProxyTUN && uplink.V4IfIndex != 0 {
		ifIdx := uplink.V4IfIndex
		dialer.Control = func(_, _ string, rawConn syscall.RawConn) error {
			return bindRawConnToInterfaceV4(rawConn, ifIdx)
		}
	}
	tr := &http.Transport{
		Proxy:                 nil, // Never route LAN UPnP router requests through HTTP_PROXY.
		DialContext:           dialer.DialContext,
		DisableKeepAlives:     true,
		ResponseHeaderTimeout: 700 * time.Millisecond,
	}
	return &http.Client{
		Timeout:   800 * time.Millisecond,
		Transport: tr,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func mapUDPPortUPnPAtLocation(ctx context.Context, locationURL string, localIP net.IP, localPort uint16, leaseSec uint32, uplink PhysicalUplink, allowLoopback bool) (*PortMapping, error) {
	if !isAllowedUPnPLocation(locationURL, allowLoopback) {
		return nil, errors.New("disallowed UPnP location URL")
	}

	httpClient := newUPnPHTTPClient(uplink, allowLoopback)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, locationURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, upnpMaxDescBytes))
	_ = resp.Body.Close()
	if readErr != nil {
		return nil, readErr
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("UPnP description HTTP %d", resp.StatusCode)
	}

	var desc upnpRootDesc
	if err := xml.Unmarshal(body, &desc); err != nil {
		return nil, fmt.Errorf("parse UPnP description: %w", err)
	}
	serviceType, rawControlURL, ok := findIGDControlService(desc.Device)
	if !ok {
		return nil, errors.New("no WANIPConnection/WANPPPConnection service in IGD XML")
	}

	locURL, err := url.Parse(locationURL)
	if err != nil {
		return nil, err
	}
	baseURL := locURL
	if ub := strings.TrimSpace(desc.URLBase); ub != "" && isAllowedUPnPLocation(ub, allowLoopback) {
		if parsedUB, ubErr := url.Parse(ub); ubErr == nil && parsedUB.Hostname() == locURL.Hostname() {
			baseURL = parsedUB
		}
	}
	ctrlRel, err := url.Parse(rawControlURL)
	if err != nil {
		return nil, err
	}
	resolvedCtrl := baseURL.ResolveReference(ctrlRel)
	controlURL := resolvedCtrl.String()
	if !isAllowedUPnPLocation(controlURL, allowLoopback) || resolvedCtrl.Hostname() != locURL.Hostname() {
		return nil, errors.New("disallowed UPnP control URL")
	}

	extIP, err := upnpGetExternalIP(ctx, httpClient, controlURL, serviceType)
	if err != nil {
		return nil, err
	}
	if !IsPublicIPv4(extIP) {
		return nil, fmt.Errorf("UPnP external IP %s is not public (CGNAT or double NAT)", extIP)
	}

	grantedLease := leaseSec
	if err := upnpAddPortMapping(ctx, httpClient, controlURL, serviceType, localIP.To4().String(), localPort, localPort, grantedLease); err != nil {
		// Some consumer routers reject non-zero leases with UPnP error 725 (OnlyPermanentLeasesSupported).
		if strings.Contains(err.Error(), "725") && grantedLease != 0 {
			grantedLease = 0
			if retryErr := upnpAddPortMapping(ctx, httpClient, controlURL, serviceType, localIP.To4().String(), localPort, localPort, 0); retryErr != nil {
				return nil, retryErr
			}
		} else {
			return nil, err
		}
	}

	clientIPStr := localIP.To4().String()
	return &PortMapping{
		Protocol:     "UPnP-IGD",
		InternalIP:   append(net.IP(nil), localIP.To4()...),
		InternalPort: localPort,
		ExternalIP:   extIP,
		ExternalPort: localPort,
		LeaseSeconds: grantedLease,
		renewFn: func(rCtx context.Context) error {
			return upnpAddPortMapping(rCtx, httpClient, controlURL, serviceType, clientIPStr, localPort, localPort, grantedLease)
		},
		releaseFn: func(rCtx context.Context) error {
			return upnpDeletePortMapping(rCtx, httpClient, controlURL, serviceType, localPort)
		},
	}, nil
}

func upnpSOAPCall(ctx context.Context, client *http.Client, controlURL, serviceType, action, bodyInner string) ([]byte, error) {
	envelope := `<?xml version="1.0"?>` +
		`<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/">` +
		`<s:Body><u:` + action + ` xmlns:u="` + serviceType + `">` + bodyInner + `</u:` + action + `></s:Body></s:Envelope>`

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, controlURL, bytes.NewBufferString(envelope))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", `text/xml; charset="utf-8"`)
	req.Header.Set("SOAPAction", `"`+serviceType+"#"+action+`"`)

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, 32*1024))
	_ = resp.Body.Close()
	if readErr != nil {
		return nil, readErr
	}
	if resp.StatusCode != http.StatusOK {
		return respBody, fmt.Errorf("UPnP %s HTTP %d: %s", action, resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return respBody, nil
}

func upnpGetExternalIP(ctx context.Context, client *http.Client, controlURL, serviceType string) (net.IP, error) {
	raw, err := upnpSOAPCall(ctx, client, controlURL, serviceType, "GetExternalIPAddress", "")
	if err != nil {
		return nil, err
	}
	ipStr := extractXMLElementText(raw, "NewExternalIPAddress")
	ip := net.ParseIP(strings.TrimSpace(ipStr)).To4()
	if ip == nil || ip.IsUnspecified() {
		return nil, fmt.Errorf("UPnP GetExternalIPAddress returned invalid IP %q", ipStr)
	}
	return ip, nil
}

func upnpAddPortMapping(ctx context.Context, client *http.Client, controlURL, serviceType, internalIP string, internalPort, externalPort uint16, leaseSec uint32) error {
	inner := fmt.Sprintf(
		"<NewRemoteHost></NewRemoteHost>"+
			"<NewExternalPort>%d</NewExternalPort>"+
			"<NewProtocol>UDP</NewProtocol>"+
			"<NewInternalPort>%d</NewInternalPort>"+
			"<NewInternalClient>%s</NewInternalClient>"+
			"<NewEnabled>1</NewEnabled>"+
			"<NewPortMappingDescription>%s</NewPortMappingDescription>"+
			"<NewLeaseDuration>%d</NewLeaseDuration>",
		externalPort, internalPort, internalIP, portMapDescription, leaseSec,
	)
	_, err := upnpSOAPCall(ctx, client, controlURL, serviceType, "AddPortMapping", inner)
	return err
}

func upnpDeletePortMapping(ctx context.Context, client *http.Client, controlURL, serviceType string, externalPort uint16) error {
	inner := fmt.Sprintf(
		"<NewRemoteHost></NewRemoteHost>"+
			"<NewExternalPort>%d</NewExternalPort>"+
			"<NewProtocol>UDP</NewProtocol>",
		externalPort,
	)
	_, err := upnpSOAPCall(ctx, client, controlURL, serviceType, "DeletePortMapping", inner)
	return err
}

func extractXMLElementText(raw []byte, localName string) string {
	dec := xml.NewDecoder(bytes.NewReader(raw))
	for {
		tok, err := dec.Token()
		if err != nil {
			return ""
		}
		se, ok := tok.(xml.StartElement)
		if !ok || !strings.EqualFold(se.Name.Local, localName) {
			continue
		}
		var text string
		if err := dec.DecodeElement(&text, &se); err == nil {
			return text
		}
		return ""
	}
}
