package signaling

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	wsClientReadTimeout  = 50 * time.Second
	wsClientReadLimit    = 256 * 1024
	wsClientWriteTimeout = 5 * time.Second
	wsClientLeaveTimeout = 500 * time.Millisecond
)

// RejectionError reports an explicit signaling error frame returned by the server.
type RejectionError struct {
	Request string
	Code    string
	Message string
}

func (e *RejectionError) Error() string {
	return fmt.Sprintf("server rejected %s (%s): %s", e.Request, e.Code, e.Message)
}

// EventHandlers receives asynchronous room signaling events pushed by the server.
type EventHandlers struct {
	OnPeerSync   func(evt protocol.PeerSyncEvent)
	OnPeerLeft   func(evt protocol.PeerLeftEvent)
	OnRoomRoster func(evt protocol.RoomRosterEvent)
	OnPunchStart func(evt protocol.PunchStartEvent)
	OnError      func(evt protocol.ErrorPayload)
}

// Client manages the WebSocket signaling session between an Agent and the public server.
type Client struct {
	conn    *websocket.Conn
	writeMu sync.Mutex
	closed  chan struct{}
	once    sync.Once
}

// Dial connects to the signaling endpoint. Plaintext WebSockets are for local development only.
func Dial(ctx context.Context, serverURL string) (*Client, error) {
	if _, err := parseServerURL(serverURL); err != nil {
		return nil, err
	}
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, serverURL, nil)
	if err != nil {
		return nil, fmt.Errorf("dial signaling %s: %w", serverURL, err)
	}
	conn.SetReadLimit(wsClientReadLimit)
	return &Client{
		conn:   conn,
		closed: make(chan struct{}),
	}, nil
}

// ServerEndpoints holds the UDP endpoints advertised by GET /api/info.
type ServerEndpoints struct {
	RelayAddr string
	Echo2Addr string
}

// FetchServerInfo fetches the server's advertised primary UDP relay address and
// optional secondary UDP Echo address used for dual-port symmetric NAT detection.
func FetchServerInfo(ctx context.Context, serverURL string) (ServerEndpoints, error) {
	endpoint, err := parseServerURL(serverURL)
	if err != nil {
		return ServerEndpoints{}, err
	}
	infoURL := url.URL{Scheme: "https", Host: endpoint.Host, Path: "/api/info"}
	if endpoint.Scheme == "ws" {
		infoURL.Scheme = "http"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, infoURL.String(), nil)
	if err != nil {
		return ServerEndpoints{}, err
	}
	client := http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		return ServerEndpoints{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ServerEndpoints{}, fmt.Errorf("GET /api/info: %s", resp.Status)
	}
	var info struct {
		RelayAddr string `json:"relay_addr"`
		Echo2Addr string `json:"echo2_addr"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&info); err != nil {
		return ServerEndpoints{}, fmt.Errorf("decode /api/info: %w", err)
	}
	if info.RelayAddr == "" {
		return ServerEndpoints{}, errors.New("server did not advertise a UDP relay address")
	}
	relayAddr, err := normalizeAdvertisedUDPAddr(endpoint.Hostname(), info.RelayAddr)
	if err != nil {
		return ServerEndpoints{}, fmt.Errorf("invalid advertised UDP relay address %q", info.RelayAddr)
	}
	var echo2Addr string
	if info.Echo2Addr != "" {
		if norm, err := normalizeAdvertisedUDPAddr(endpoint.Hostname(), info.Echo2Addr); err == nil {
			echo2Addr = norm
		}
	}
	return ServerEndpoints{
		RelayAddr: relayAddr,
		Echo2Addr: echo2Addr,
	}, nil
}

func normalizeAdvertisedUDPAddr(fallbackHost, raw string) (string, error) {
	host, port, err := net.SplitHostPort(raw)
	if err != nil {
		return "", err
	}
	if host == "" || net.ParseIP(host).IsUnspecified() {
		return net.JoinHostPort(fallbackHost, port), nil
	}
	return raw, nil
}

// RelayAddr returns the UDP address advertised by the signaling server.
func RelayAddr(ctx context.Context, serverURL string) (string, error) {
	info, err := FetchServerInfo(ctx, serverURL)
	if err != nil {
		return "", err
	}
	return info.RelayAddr, nil
}

func parseServerURL(serverURL string) (*url.URL, error) {
	endpoint, err := url.Parse(serverURL)
	if err != nil {
		return nil, fmt.Errorf("parse signaling URL: %w", err)
	}
	if endpoint.Hostname() == "" || (endpoint.Scheme != "ws" && endpoint.Scheme != "wss") {
		return nil, errors.New("signaling URL must use ws:// or wss:// and include a host")
	}
	if endpoint.Scheme == "ws" {
		host := endpoint.Hostname()
		if !strings.EqualFold(host, "localhost") && !net.ParseIP(host).IsLoopback() {
			return nil, errors.New("signaling outside loopback requires wss://")
		}
	}
	return endpoint, nil
}

// JoinRoom sends a join_room request and waits for the server's room_joined confirmation.
func (c *Client) JoinRoom(ctx context.Context, req protocol.JoinRoomRequest) (protocol.RoomJoinedResponse, error) {
	if err := c.send(protocol.MsgJoinRoom, req); err != nil {
		return protocol.RoomJoinedResponse{}, err
	}
	return awaitReply[protocol.RoomJoinedResponse](ctx, c, protocol.MsgRoomJoined, "join_room")
}

// ListRooms sends a list_rooms request and returns the lobby's room list.
func (c *Client) ListRooms(ctx context.Context, groupSecret string) ([]protocol.RoomSummary, error) {
	if err := c.send(protocol.MsgListRooms, protocol.ListRoomsRequest{GroupSecret: groupSecret}); err != nil {
		return nil, err
	}
	return awaitReply[[]protocol.RoomSummary](ctx, c, protocol.MsgRoomList, "list_rooms")
}

// awaitReply reads signaling frames until the expected reply type or an error frame arrives.
// It must be called before RunLoop starts reading from the connection.
func awaitReply[T any](ctx context.Context, c *Client, want protocol.MessageType, request string) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, fmt.Errorf("read %s response: %w", request, err)
	}
	deadline := time.Now().Add(10 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = c.conn.SetReadDeadline(deadline)

	stopWatch := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			_ = c.conn.SetReadDeadline(time.Now())
		case <-stopWatch:
		}
	}()
	defer func() {
		close(stopWatch)
		<-watcherDone
		_ = c.conn.SetReadDeadline(time.Time{})
	}()

	for {
		_, raw, err := c.conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return zero, fmt.Errorf("read %s response: %w", request, ctx.Err())
			}
			return zero, fmt.Errorf("read %s response: %w", request, err)
		}
		var env protocol.Envelope
		if err := json.Unmarshal(raw, &env); err != nil {
			return zero, fmt.Errorf("decode signaling envelope: %w", err)
		}

		switch env.Type {
		case want:
			return protocol.UnmarshalPayload[T](env)
		case protocol.MsgError:
			ep, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](env)
			return zero, &RejectionError{
				Request: request,
				Code:    ep.Code,
				Message: ep.Message,
			}
		}
	}
}

// RunLoop continuously reads server-pushed signaling events until ctx is canceled
// or the WebSocket disconnects.
func (c *Client) RunLoop(ctx context.Context, h EventHandlers) error {
	done := make(chan struct{})
	defer close(done)

	_ = c.conn.SetReadDeadline(time.Now().Add(wsClientReadTimeout))
	defaultPing := c.conn.PingHandler()
	c.conn.SetPingHandler(func(appData string) error {
		_ = c.conn.SetReadDeadline(time.Now().Add(wsClientReadTimeout))
		return defaultPing(appData)
	})
	c.conn.SetPongHandler(func(string) error {
		return c.conn.SetReadDeadline(time.Now().Add(wsClientReadTimeout))
	})

	// Close the underlying connection when ctx is canceled so ReadMessage unblocks promptly.
	go func() {
		select {
		case <-ctx.Done():
			_ = c.sendWithTimeout(protocol.MsgLeaveRoom, nil, wsClientLeaveTimeout)
			_ = c.Close()
		case <-done:
		}
	}()

	// Periodic application-level ping keeps NAT/LB WebSocket connections alive.
	go func() {
		ticker := time.NewTicker(20 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				if err := c.send(protocol.MsgPing, nil); err != nil {
					_ = c.Close()
					return
				}
			}
		}
	}()

	for {
		_, raw, err := c.conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		_ = c.conn.SetReadDeadline(time.Now().Add(wsClientReadTimeout))

		var env protocol.Envelope
		if err := json.Unmarshal(raw, &env); err != nil {
			continue
		}

		switch env.Type {
		case protocol.MsgPeerSync:
			if h.OnPeerSync != nil {
				if evt, err := protocol.UnmarshalPayload[protocol.PeerSyncEvent](env); err == nil {
					h.OnPeerSync(evt)
				}
			}
		case protocol.MsgPeerLeft:
			if h.OnPeerLeft != nil {
				if evt, err := protocol.UnmarshalPayload[protocol.PeerLeftEvent](env); err == nil {
					h.OnPeerLeft(evt)
				}
			}
		case protocol.MsgRoomRoster:
			if h.OnRoomRoster != nil {
				if evt, err := protocol.UnmarshalPayload[protocol.RoomRosterEvent](env); err == nil {
					h.OnRoomRoster(evt)
				}
			}
		case protocol.MsgPunchStart:
			if h.OnPunchStart != nil {
				if evt, err := protocol.UnmarshalPayload[protocol.PunchStartEvent](env); err == nil {
					h.OnPunchStart(evt)
				}
			}
		case protocol.MsgError:
			if h.OnError != nil {
				if evt, err := protocol.UnmarshalPayload[protocol.ErrorPayload](env); err == nil {
					h.OnError(evt)
				}
			}
		}
	}
}

// LeaveRoom notifies the server of an intentional room departure.
func (c *Client) LeaveRoom() error {
	return c.send(protocol.MsgLeaveRoom, nil)
}

// UpdateEndpoints publishes freshly probed LAN/IPv6/IPv4 candidates to re-trigger hole punching.
func (c *Client) UpdateEndpoints(eps protocol.Endpoints) error {
	return c.send(protocol.MsgEndpointsUpdate, protocol.EndpointsUpdateRequest{
		Endpoints: eps,
	})
}

// Close closes the WebSocket connection.
func (c *Client) Close() error {
	var err error
	c.once.Do(func() {
		close(c.closed)
		err = c.conn.Close()
	})
	return err
}

func (c *Client) send(msgType protocol.MessageType, payload any) error {
	return c.sendWithTimeout(msgType, payload, wsClientWriteTimeout)
}

func (c *Client) sendWithTimeout(msgType protocol.MessageType, payload any, timeout time.Duration) error {
	select {
	case <-c.closed:
		return errors.New("signaling client closed")
	default:
	}

	raw, err := protocol.MarshalEnvelope(msgType, payload)
	if err != nil {
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(timeout))
	return c.conn.WriteMessage(websocket.TextMessage, raw)
}
