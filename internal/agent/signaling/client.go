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
	OnPeerSync             func(evt protocol.PeerSyncEvent)
	OnPeerLeft             func(evt protocol.PeerLeftEvent)
	OnRoomRoster           func(evt protocol.RoomRosterEvent)
	OnRoomTopologyUpdate   func(evt protocol.RoomTopologyUpdateEvent)
	OnRoomKicked           func(evt protocol.RoomKickedEvent)
	OnRoomModerationUpdate func(evt protocol.RoomModerationUpdate)
	OnPunchStart           func(evt protocol.PunchStartEvent)
	OnError                func(evt protocol.ErrorPayload)

	// On-demand Guest<->Guest shortcut callbacks.
	OnShortcutSync     func(evt protocol.ShortcutSyncEvent)
	OnShortcutTeardown func(evt protocol.ShortcutTeardown)

	// Direct 1-to-1 file transfer callbacks.
	OnTransferOffer  func(evt protocol.TransferOffer)
	OnTransferAccept func(evt protocol.TransferAccept)
	OnTransferReject func(evt protocol.TransferReject)
	OnTransferReady  func(evt protocol.TransferReady)
	OnTransferCancel func(evt protocol.TransferCancel)
	OnTransferDone   func(evt protocol.TransferDone)

	// Room shared shelf callbacks.
	OnShelfSync        func(evt protocol.ShelfSyncEvent)
	OnShelfPullRequest func(evt protocol.ShelfPullRequest)
	OnShelfPullGrant   func(evt protocol.ShelfPullGrant)
	OnShelfPullDeny    func(evt protocol.ShelfPullDeny)

	// Voice channel and dual-SFU routing callbacks.
	OnVoiceJoined        func(evt protocol.VoiceJoinedResponse)
	OnVoiceRoster        func(evt protocol.VoiceRosterEvent)
	OnVoiceRouteUpdate   func(evt protocol.VoiceRouteUpdate)
	OnVoiceKeyDistribute func(evt protocol.VoiceKeyDistribute)
	OnVoiceChannelList   func(channels []protocol.VoiceChannelSummary)

	// In-room game live streaming callbacks.
	OnStreamSync     func(evt protocol.StreamSyncEvent)
	OnStreamTopology func(evt protocol.StreamTopologyEvent)
}

// Client manages the WebSocket signaling session between an Agent and the public server.
type Client struct {
	conn        *websocket.Conn
	writeMu     sync.Mutex
	pendingMu   sync.Mutex
	pendingEnvs []protocol.Envelope
	closed      chan struct{}
	once        sync.Once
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

// ListVoiceChannels fetches available lobby and room voice channels.
func (c *Client) ListVoiceChannels(ctx context.Context, groupSecret string) ([]protocol.VoiceChannelSummary, error) {
	if err := c.send(protocol.MsgListVoiceChannels, protocol.ListVoiceChannelsRequest{GroupSecret: groupSecret}); err != nil {
		return nil, err
	}
	return awaitReply[[]protocol.VoiceChannelSummary](ctx, c, protocol.MsgVoiceChannelList, "list_voice_channels")
}

// JoinVoice joins (or creates) a voice channel without requiring a TUN adapter or game room.
func (c *Client) JoinVoice(ctx context.Context, req protocol.VoiceJoinRequest) (protocol.VoiceJoinedResponse, error) {
	if err := c.send(protocol.MsgVoiceJoin, req); err != nil {
		return protocol.VoiceJoinedResponse{}, err
	}
	return awaitReply[protocol.VoiceJoinedResponse](ctx, c, protocol.MsgVoiceJoined, "voice_join")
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
		default:
			// Buffer early asynchronous push frames (e.g. MsgVoiceKeyDistribute, MsgPunchStart)
			// so RunLoop dispatches them immediately instead of silently dropping them.
			c.pendingMu.Lock()
			if len(c.pendingEnvs) < 64 {
				c.pendingEnvs = append(c.pendingEnvs, env)
			}
			c.pendingMu.Unlock()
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

	// Drain any asynchronous server events buffered during pre-loop handshake (awaitReply).
	c.pendingMu.Lock()
	queued := c.pendingEnvs
	c.pendingEnvs = nil
	c.pendingMu.Unlock()
	for _, env := range queued {
		dispatchEnvelope(env, h)
	}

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

		dispatchEnvelope(env, h)
	}
}

func dispatchEnvelope(env protocol.Envelope, h EventHandlers) {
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
	case protocol.MsgRoomTopologyUpdate:
		if h.OnRoomTopologyUpdate != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.RoomTopologyUpdateEvent](env); err == nil {
				h.OnRoomTopologyUpdate(evt)
			}
		}
	case protocol.MsgRoomKicked:
		if h.OnRoomKicked != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.RoomKickedEvent](env); err == nil {
				h.OnRoomKicked(evt)
			}
		}
	case protocol.MsgRoomModerationUpdate:
		if h.OnRoomModerationUpdate != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.RoomModerationUpdate](env); err == nil {
				h.OnRoomModerationUpdate(evt)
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
	case protocol.MsgShortcutSync:
		if h.OnShortcutSync != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.ShortcutSyncEvent](env); err == nil {
				h.OnShortcutSync(evt)
			}
		}
	case protocol.MsgShortcutTeardown:
		if h.OnShortcutTeardown != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.ShortcutTeardown](env); err == nil {
				h.OnShortcutTeardown(evt)
			}
		}
	case protocol.MsgTransferOffer:
		if h.OnTransferOffer != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.TransferOffer](env); err == nil {
				h.OnTransferOffer(evt)
			}
		}
	case protocol.MsgTransferAccept:
		if h.OnTransferAccept != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.TransferAccept](env); err == nil {
				h.OnTransferAccept(evt)
			}
		}
	case protocol.MsgTransferReject:
		if h.OnTransferReject != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.TransferReject](env); err == nil {
				h.OnTransferReject(evt)
			}
		}
	case protocol.MsgTransferReady:
		if h.OnTransferReady != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.TransferReady](env); err == nil {
				h.OnTransferReady(evt)
			}
		}
	case protocol.MsgTransferCancel:
		if h.OnTransferCancel != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.TransferCancel](env); err == nil {
				h.OnTransferCancel(evt)
			}
		}
	case protocol.MsgTransferDone:
		if h.OnTransferDone != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.TransferDone](env); err == nil {
				h.OnTransferDone(evt)
			}
		}
	case protocol.MsgShelfSync:
		if h.OnShelfSync != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.ShelfSyncEvent](env); err == nil {
				h.OnShelfSync(evt)
			}
		}
	case protocol.MsgShelfPullRequest:
		if h.OnShelfPullRequest != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.ShelfPullRequest](env); err == nil {
				h.OnShelfPullRequest(evt)
			}
		}
	case protocol.MsgShelfPullGrant:
		if h.OnShelfPullGrant != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.ShelfPullGrant](env); err == nil {
				h.OnShelfPullGrant(evt)
			}
		}
	case protocol.MsgShelfPullDeny:
		if h.OnShelfPullDeny != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.ShelfPullDeny](env); err == nil {
				h.OnShelfPullDeny(evt)
			}
		}
	case protocol.MsgVoiceJoined:
		if h.OnVoiceJoined != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](env); err == nil {
				h.OnVoiceJoined(evt)
			}
		}
	case protocol.MsgVoiceRoster:
		if h.OnVoiceRoster != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](env); err == nil {
				h.OnVoiceRoster(evt)
			}
		}
	case protocol.MsgVoiceRouteUpdate:
		if h.OnVoiceRouteUpdate != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](env); err == nil {
				h.OnVoiceRouteUpdate(evt)
			}
		}
	case protocol.MsgVoiceKeyDistribute:
		if h.OnVoiceKeyDistribute != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.VoiceKeyDistribute](env); err == nil {
				h.OnVoiceKeyDistribute(evt)
			}
		}
	case protocol.MsgVoiceChannelList:
		if h.OnVoiceChannelList != nil {
			if list, err := protocol.UnmarshalPayload[[]protocol.VoiceChannelSummary](env); err == nil {
				h.OnVoiceChannelList(list)
			}
		}
	case protocol.MsgStreamSync:
		if h.OnStreamSync != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.StreamSyncEvent](env); err == nil {
				h.OnStreamSync(evt)
			}
		}
	case protocol.MsgStreamTopology:
		if h.OnStreamTopology != nil {
			if evt, err := protocol.UnmarshalPayload[protocol.StreamTopologyEvent](env); err == nil {
				h.OnStreamTopology(evt)
			}
		}
	}
}

// Send transmits an arbitrary typed signaling message over the active WebSocket.
func (c *Client) Send(msgType protocol.MessageType, payload any) error {
	return c.send(msgType, payload)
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

// SetRoomTopology requests a dynamic room topology change (Star with arbitrary Hub or Full Mesh).
func (c *Client) SetRoomTopology(mode protocol.TopologyMode, hubPeerID uint64) error {
	return c.send(protocol.MsgRoomSetTopology, protocol.RoomSetTopologyRequest{
		Mode:      mode,
		HubPeerID: hubPeerID,
	})
}

// TransferRoomOwner transfers room ownership privileges to another online member.
func (c *Client) TransferRoomOwner(targetPeerID uint64) error {
	return c.send(protocol.MsgRoomTransferOwner, protocol.RoomTransferOwnerRequest{
		TargetPeerID: targetPeerID,
	})
}

// KickRoomPeer requests immediate removal of targetPeerID by the room owner.
func (c *Client) KickRoomPeer(targetPeerID uint64, reason string) error {
	return c.send(protocol.MsgRoomKickPeer, protocol.RoomKickPeerRequest{
		TargetPeerID: targetPeerID,
		Reason:       reason,
	})
}

// SetRoomLocked toggles whether new guests are blocked from joining the room.
func (c *Client) SetRoomLocked(locked bool) error {
	return c.send(protocol.MsgRoomSetLock, protocol.RoomSetLockRequest{
		Locked: locked,
	})
}

// SetVoiceMemberMuted enforces or lifts server-side voice mute on a room voice member.
func (c *Client) SetVoiceMemberMuted(channelID string, targetPeerID uint64, serverMuted bool) error {
	return c.send(protocol.MsgVoiceMuteMember, protocol.VoiceMuteMemberRequest{
		ChannelID:    channelID,
		TargetPeerID: targetPeerID,
		ServerMuted:  serverMuted,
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
