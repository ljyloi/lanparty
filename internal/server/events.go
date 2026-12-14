package server

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	eventMaxRetainedPerRoom = 32
	eventMaxRetainedLobby   = 128
	eventPublishRatePerSec  = 10.0
	eventPublishBurst       = 20.0
	eventHTTPMaxBodyBytes   = 64 * 1024
)

var (
	errEventPayloadTooLarge = errors.New("event payload exceeds 16 KiB limit")
	errEventRateLimited     = errors.New("event publish rate limit exceeded")
	errEventForbidden       = errors.New("event action forbidden")
	errEventInvalid         = errors.New("invalid event request")
)

var eventWSUpgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	CheckOrigin:     checkSafeEventWSOrigin,
}

// checkSafeEventWSOrigin permits native/bot clients (no Origin header) and
// strictly same-origin browser upgrades; cross-origin upgrades are rejected.
func checkSafeEventWSOrigin(r *http.Request) bool {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return false
	}
	return strings.EqualFold(u.Host, r.Host)
}

// LoadEventTokensFile loads a JSON array of EventTokenConfig entries from disk.
func LoadEventTokensFile(path string) ([]EventTokenConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read event tokens file %q: %w", path, err)
	}
	var tokens []EventTokenConfig
	if err := json.Unmarshal(raw, &tokens); err != nil {
		return nil, fmt.Errorf("parse event tokens file %q: %w", path, err)
	}
	for i := range tokens {
		tokens[i].Token = strings.TrimSpace(tokens[i].Token)
		tokens[i].AppID = strings.TrimSpace(tokens[i].AppID)
		tokens[i].AppName = strings.TrimSpace(tokens[i].AppName)
		if tokens[i].Token == "" {
			return nil, fmt.Errorf("event token entry %d has empty token", i)
		}
		if len(tokens[i].AppID) > protocol.MaxEventAppFieldLen || len(tokens[i].AppName) > protocol.MaxEventAppFieldLen {
			return nil, fmt.Errorf("event token entry %d app_id/app_name exceeds %d bytes", i, protocol.MaxEventAppFieldLen)
		}
	}
	return tokens, nil
}

func cloneEventTokenConfigs(src []EventTokenConfig) []EventTokenConfig {
	if len(src) == 0 {
		return nil
	}
	out := make([]EventTokenConfig, 0, len(src))
	for _, t := range src {
		if strings.TrimSpace(t.Token) == "" {
			continue
		}
		cp := EventTokenConfig{
			Token:   strings.TrimSpace(t.Token),
			AppID:   strings.TrimSpace(t.AppID),
			AppName: strings.TrimSpace(t.AppName),
			Scopes:  append([]string(nil), t.Scopes...),
			Rooms:   append([]string(nil), t.Rooms...),
		}
		out = append(out, cp)
	}
	return out
}

func (t EventTokenConfig) hasScope(want string) bool {
	for _, s := range t.Scopes {
		if s == want {
			return true
		}
	}
	return false
}

func (t EventTokenConfig) canPublish(topic string) bool {
	if protocol.IsSystemTopic(topic) {
		return false
	}
	for _, s := range t.Scopes {
		if s == "event:publish:*" || s == "event:publish:**" {
			return true
		}
		if strings.HasPrefix(s, "event:publish:") {
			pat := strings.TrimPrefix(s, "event:publish:")
			if protocol.MatchEventTopic(pat, topic) {
				return true
			}
		}
	}
	return false
}

func (t EventTokenConfig) canSubscribeTopic(topic string) bool {
	for _, s := range t.Scopes {
		if s == "event:subscribe:*" || s == "event:subscribe:**" {
			return true
		}
		if strings.HasPrefix(s, "event:subscribe:") {
			pat := strings.TrimPrefix(s, "event:subscribe:")
			if protocol.MatchEventTopic(pat, topic) {
				return true
			}
		}
	}
	return false
}

func (t EventTokenConfig) canSubscribePattern(reqPattern string) bool {
	for _, s := range t.Scopes {
		if s == "event:subscribe:*" || s == "event:subscribe:**" {
			return true
		}
		if strings.HasPrefix(s, "event:subscribe:") {
			scopePat := strings.TrimPrefix(s, "event:subscribe:")
			if scopeSubsumesPattern(scopePat, reqPattern) {
				return true
			}
		}
	}
	return false
}

// scopeSubsumesPattern reports whether a token's granted topic pattern covers
// every concrete topic matched by reqPattern.
func scopeSubsumesPattern(scopePat, reqPattern string) bool {
	if scopePat == "" || reqPattern == "" {
		return false
	}
	if scopePat == "*" || scopePat == "**" {
		return true
	}
	if scopePat == reqPattern {
		return true
	}
	if reqPattern == "*" || reqPattern == "**" {
		return false
	}
	sSegs := strings.Split(scopePat, ".")
	rSegs := strings.Split(reqPattern, ".")
	for i := 0; i < len(sSegs); i++ {
		if sSegs[i] == "**" {
			return i == len(sSegs)-1
		}
		if i >= len(rSegs) {
			return false
		}
		if rSegs[i] == "**" {
			return false
		}
		if sSegs[i] == "*" {
			continue
		}
		if rSegs[i] == "*" {
			return false
		}
		if sSegs[i] != rSegs[i] {
			return false
		}
	}
	return len(sSegs) == len(rSegs)
}

func (t EventTokenConfig) canAccessRoom(scope protocol.EventScope, roomCode string) bool {
	if len(t.Rooms) == 0 {
		return true
	}
	for _, allowed := range t.Rooms {
		if allowed == "*" {
			return true
		}
		if scope == protocol.EventScopeLobby && allowed == string(protocol.EventScopeLobby) {
			return true
		}
		if scope == protocol.EventScopeRoom && roomCode != "" && roomCode != "*" && allowed == roomCode {
			return true
		}
	}
	return false
}

type eventRateLimiter struct {
	mu         sync.Mutex
	tokens     float64
	rate       float64
	burst      float64
	lastRefill time.Time
}

func newEventRateLimiter(rate, burst float64) *eventRateLimiter {
	return &eventRateLimiter{
		tokens:     burst,
		rate:       rate,
		burst:      burst,
		lastRefill: time.Now(),
	}
}

func (rl *eventRateLimiter) allow(now time.Time) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	if now.After(rl.lastRefill) {
		elapsed := now.Sub(rl.lastRefill).Seconds()
		rl.tokens += elapsed * rl.rate
		if rl.tokens > rl.burst {
			rl.tokens = rl.burst
		}
		rl.lastRefill = now
	}
	if rl.tokens < 1.0 {
		return false
	}
	rl.tokens -= 1.0
	return true
}

type eventSink interface {
	send(msgType protocol.MessageType, payload any) error
	sendRaw(data []byte) error
	close()
}

type eventWSClient struct {
	conn      *websocket.Conn
	sendMu    sync.Mutex
	sendCh    chan []byte
	doneCh    chan struct{}
	closeOnce sync.Once

	token   EventTokenConfig
	limiter *eventRateLimiter
}

func newEventWSClient(conn *websocket.Conn, tok EventTokenConfig) *eventWSClient {
	return &eventWSClient{
		conn:    conn,
		sendCh:  make(chan []byte, wsSendQueueSize),
		doneCh:  make(chan struct{}),
		token:   tok,
		limiter: newEventRateLimiter(eventPublishRatePerSec, eventPublishBurst),
	}
}

func (c *eventWSClient) close() {
	c.closeOnce.Do(func() {
		close(c.doneCh)
		_ = c.conn.Close()
	})
}

func (c *eventWSClient) send(msgType protocol.MessageType, payload any) error {
	data, err := protocol.MarshalEnvelope(msgType, payload)
	if err != nil {
		return err
	}
	return c.sendRaw(data)
}

func (c *eventWSClient) sendRaw(data []byte) error {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	select {
	case <-c.doneCh:
		return errors.New("event websocket client closed")
	default:
	}
	select {
	case <-c.doneCh:
		return errors.New("event websocket client closed")
	case c.sendCh <- data:
		return nil
	default:
		c.close()
		return errors.New("event websocket send queue full")
	}
}

func (c *eventWSClient) sendError(code, msg string) {
	_ = c.send(protocol.MsgError, protocol.ErrorPayload{
		Code:    code,
		Message: msg,
	})
}

func (c *eventWSClient) writePump() {
	ticker := time.NewTicker(wsPingPeriod)
	defer func() {
		ticker.Stop()
		c.close()
	}()

	for {
		select {
		case <-c.doneCh:
			return
		case data := <-c.sendCh:
			_ = c.conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
			if err := c.conn.WriteMessage(websocket.TextMessage, data); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

type eventSubKey struct {
	scope    protocol.EventScope
	roomCode string // "" for lobby; concrete roomCode or "*" (global bots only) for room
}

type eventSubscriber struct {
	sink  eventSink
	token *EventTokenConfig // nil for room *wsClient; non-nil for *eventWSClient
	subs  map[eventSubKey]map[string]struct{}
}

func (es *eventSubscriber) totalPatterns() int {
	n := 0
	for _, pats := range es.subs {
		n += len(pats)
	}
	return n
}

func (es *eventSubscriber) matches(scope protocol.EventScope, roomCode, topic string) bool {
	if es.token != nil {
		if !es.token.canSubscribeTopic(topic) {
			return false
		}
		if !es.token.canAccessRoom(scope, roomCode) {
			return false
		}
	}
	if scope == protocol.EventScopeLobby {
		for pat := range es.subs[eventSubKey{scope: protocol.EventScopeLobby}] {
			if protocol.MatchEventTopic(pat, topic) {
				return true
			}
		}
		return false
	}
	if pats := es.subs[eventSubKey{scope: protocol.EventScopeRoom, roomCode: roomCode}]; len(pats) > 0 {
		for pat := range pats {
			if protocol.MatchEventTopic(pat, topic) {
				return true
			}
		}
	}
	if pats := es.subs[eventSubKey{scope: protocol.EventScopeRoom, roomCode: "*"}]; len(pats) > 0 {
		for pat := range pats {
			if protocol.MatchEventTopic(pat, topic) {
				return true
			}
		}
	}
	return false
}

type retainStoreKey struct {
	scope     protocol.EventScope
	roomCode  string
	topic     string
	retainKey string
}

type retainedEvent struct {
	key         retainStoreKey
	msg         protocol.EventMessage
	ownerPeerID uint64
	ownerClient eventSink
	roomID      uint64
	expiresAt   time.Time
	updatedAt   time.Time
	seq         uint64
}

type eventPublishOptions struct {
	req         protocol.EventPublishRequest
	scope       protocol.EventScope
	roomCode    string
	roomID      uint64
	source      protocol.EventSource
	ownerPeerID uint64
	ownerClient eventSink
	isHost      bool
	isSystem    bool
	isBot       bool
}

type eventBus struct {
	tokens      []EventTokenConfig
	tokenHashes [][32]byte

	mu           sync.Mutex
	subscribers  map[eventSink]*eventSubscriber
	retained     map[retainStoreKey]*retainedEvent
	retainedSeq  uint64
	httpLimiters map[int]*eventRateLimiter
	wsConns      map[*eventWSClient]struct{}
}

func newEventBus(tokens []EventTokenConfig) *eventBus {
	cloned := cloneEventTokenConfigs(tokens)
	hashes := make([][32]byte, len(cloned))
	for i, t := range cloned {
		hashes[i] = sha256.Sum256([]byte(t.Token))
	}
	return &eventBus{
		tokens:       cloned,
		tokenHashes:  hashes,
		subscribers:  make(map[eventSink]*eventSubscriber),
		retained:     make(map[retainStoreKey]*retainedEvent),
		httpLimiters: make(map[int]*eventRateLimiter),
		wsConns:      make(map[*eventWSClient]struct{}),
	}
}

// authenticateToken verifies a bearer token in constant time across all configured tokens.
func (b *eventBus) authenticateToken(raw string) (EventTokenConfig, int, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" || len(b.tokens) == 0 {
		return EventTokenConfig{}, -1, false
	}
	gotHash := sha256.Sum256([]byte(raw))
	matchedIdx := -1
	for i := range b.tokenHashes {
		if subtle.ConstantTimeCompare(b.tokenHashes[i][:], gotHash[:]) == 1 {
			matchedIdx = i
		}
	}
	if matchedIdx < 0 {
		return EventTokenConfig{}, -1, false
	}
	return b.tokens[matchedIdx], matchedIdx, true
}

func (b *eventBus) allowHTTPPublish(tokenIdx int, now time.Time) bool {
	b.mu.Lock()
	rl, ok := b.httpLimiters[tokenIdx]
	if !ok {
		rl = newEventRateLimiter(eventPublishRatePerSec, eventPublishBurst)
		b.httpLimiters[tokenIdx] = rl
	}
	b.mu.Unlock()
	return rl.allow(now)
}

func (b *eventBus) trackWS(c *eventWSClient) {
	b.mu.Lock()
	b.wsConns[c] = struct{}{}
	b.mu.Unlock()
}

func (b *eventBus) untrackWS(c *eventWSClient) {
	b.mu.Lock()
	delete(b.wsConns, c)
	b.mu.Unlock()
}

func (b *eventBus) closeAll() {
	b.mu.Lock()
	conns := make([]*eventWSClient, 0, len(b.wsConns))
	for c := range b.wsConns {
		conns = append(conns, c)
	}
	b.mu.Unlock()
	for _, c := range conns {
		c.close()
	}
}

func (b *eventBus) Subscribe(sink eventSink, token *EventTokenConfig, scope protocol.EventScope, roomCode string, patterns []string) error {
	if err := protocol.ValidateEventScope(scope); err != nil {
		return err
	}
	if len(patterns) == 0 {
		return errors.New("at least one topic pattern is required")
	}
	if scope == protocol.EventScopeLobby {
		roomCode = ""
	}
	for _, p := range patterns {
		if err := protocol.ValidateTopicPattern(p); err != nil {
			return err
		}
	}

	key := eventSubKey{scope: scope, roomCode: roomCode}

	b.mu.Lock()
	defer b.mu.Unlock()

	sub, ok := b.subscribers[sink]
	if !ok {
		var tokCopy *EventTokenConfig
		if token != nil {
			cp := *token
			tokCopy = &cp
		}
		sub = &eventSubscriber{
			sink:  sink,
			token: tokCopy,
			subs:  make(map[eventSubKey]map[string]struct{}),
		}
	}

	existing := sub.subs[key]
	added := 0
	seen := make(map[string]struct{}, len(patterns))
	for _, p := range patterns {
		if _, dup := seen[p]; dup {
			continue
		}
		seen[p] = struct{}{}
		if existing == nil {
			added++
		} else if _, has := existing[p]; !has {
			added++
		}
	}
	if sub.totalPatterns()+added > protocol.MaxEventTopicsPerSub {
		return fmt.Errorf("subscription topic limit exceeded (max %d)", protocol.MaxEventTopicsPerSub)
	}

	if existing == nil {
		existing = make(map[string]struct{}, len(seen))
		sub.subs[key] = existing
	}
	for p := range seen {
		existing[p] = struct{}{}
	}
	b.subscribers[sink] = sub
	return nil
}

func (b *eventBus) Unsubscribe(sink eventSink, scope protocol.EventScope, patterns []string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	sub, ok := b.subscribers[sink]
	if !ok {
		return
	}

	if scope == "" && len(patterns) == 0 {
		delete(b.subscribers, sink)
		return
	}

	for key, pats := range sub.subs {
		if scope != "" && key.scope != scope {
			continue
		}
		if len(patterns) == 0 {
			delete(sub.subs, key)
			continue
		}
		for _, p := range patterns {
			delete(pats, p)
		}
		if len(pats) == 0 {
			delete(sub.subs, key)
		}
	}

	if len(sub.subs) == 0 {
		delete(b.subscribers, sink)
	}
}

func (b *eventBus) UnsubscribeRoom(sink eventSink, roomCode string) {
	if roomCode == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	sub, ok := b.subscribers[sink]
	if !ok {
		return
	}
	delete(sub.subs, eventSubKey{scope: protocol.EventScopeRoom, roomCode: roomCode})
	if len(sub.subs) == 0 {
		delete(b.subscribers, sink)
	}
}

func (b *eventBus) UnsubscribeAll(sink eventSink) {
	b.mu.Lock()
	delete(b.subscribers, sink)
	b.mu.Unlock()
}

func (b *eventBus) pruneExpiredLocked(now time.Time) {
	for k, entry := range b.retained {
		if !entry.expiresAt.IsZero() && !now.Before(entry.expiresAt) {
			delete(b.retained, k)
		}
	}
}

func (b *eventBus) evictOldestInBucketLocked(scope protocol.EventScope, roomCode string) {
	var oldestKey retainStoreKey
	var oldestSeq uint64
	found := false
	for k, entry := range b.retained {
		if k.scope != scope || k.roomCode != roomCode {
			continue
		}
		if !found || entry.seq < oldestSeq {
			oldestKey = k
			oldestSeq = entry.seq
			found = true
		}
	}
	if found {
		delete(b.retained, oldestKey)
	}
}

func (b *eventBus) bucketCountLocked(scope protocol.EventScope, roomCode string) int {
	n := 0
	for k := range b.retained {
		if k.scope == scope && k.roomCode == roomCode {
			n++
		}
	}
	return n
}

func (b *eventBus) RetainedSnapshot(scope protocol.EventScope, roomCode string, patterns []string, token *EventTokenConfig) []protocol.EventMessage {
	now := time.Now()
	b.mu.Lock()
	b.pruneExpiredLocked(now)

	type item struct {
		seq uint64
		msg protocol.EventMessage
	}
	var matched []item
	for _, entry := range b.retained {
		if entry.key.scope != scope {
			continue
		}
		if scope == protocol.EventScopeRoom && roomCode != "*" && entry.key.roomCode != roomCode {
			continue
		}
		if token != nil {
			if !token.canSubscribeTopic(entry.msg.Topic) || !token.canAccessRoom(entry.msg.Scope, entry.msg.RoomCode) {
				continue
			}
		}
		ok := false
		for _, pat := range patterns {
			if protocol.MatchEventTopic(pat, entry.msg.Topic) {
				ok = true
				break
			}
		}
		if ok {
			matched = append(matched, item{seq: entry.seq, msg: cloneEventMessage(entry.msg)})
		}
	}
	b.mu.Unlock()

	sort.Slice(matched, func(i, j int) bool {
		return matched[i].seq < matched[j].seq
	})
	out := make([]protocol.EventMessage, 0, len(matched))
	for _, it := range matched {
		out = append(out, it.msg)
	}
	return out
}

func cloneEventMessage(msg protocol.EventMessage) protocol.EventMessage {
	cp := msg
	if len(msg.Payload) > 0 {
		cp.Payload = append(json.RawMessage(nil), msg.Payload...)
	}
	return cp
}

func newEventID() string {
	return "evt_" + randomHexToken(12)
}

func (b *eventBus) Publish(opts eventPublishOptions) (protocol.EventMessage, int, error) {
	req := opts.req
	scope := opts.scope
	if err := protocol.ValidateEventScope(scope); err != nil {
		return protocol.EventMessage{}, 0, fmt.Errorf("%w: %v", errEventInvalid, err)
	}
	if err := protocol.ValidateEventTopic(req.Topic); err != nil {
		return protocol.EventMessage{}, 0, fmt.Errorf("%w: %v", errEventInvalid, err)
	}
	if !opts.isSystem && protocol.IsSystemTopic(req.Topic) {
		return protocol.EventMessage{}, 0, fmt.Errorf("%w: clients cannot publish to system.* topics", errEventForbidden)
	}
	if err := protocol.ValidateRetainKey(req.RetainKey); err != nil {
		return protocol.EventMessage{}, 0, fmt.Errorf("%w: %v", errEventInvalid, err)
	}
	if req.DeleteRetained && req.RetainKey == "" {
		return protocol.EventMessage{}, 0, fmt.Errorf("%w: retain_key is required when delete_retained is true", errEventInvalid)
	}
	if !opts.isSystem {
		if len(req.Payload) > protocol.MaxEventPayloadBytes {
			return protocol.EventMessage{}, 0, errEventPayloadTooLarge
		}
		if len(req.Payload) > 0 && !json.Valid(req.Payload) {
			return protocol.EventMessage{}, 0, fmt.Errorf("%w: payload must be valid JSON", errEventInvalid)
		}
	}

	now := time.Now()
	msg := protocol.EventMessage{
		EventID:     newEventID(),
		Topic:       req.Topic,
		Scope:       scope,
		RoomCode:    opts.roomCode,
		Source:      opts.source,
		RetainKey:   req.RetainKey,
		TimestampMs: now.UnixMilli(),
	}
	if !req.DeleteRetained && len(req.Payload) > 0 {
		msg.Payload = append(json.RawMessage(nil), req.Payload...)
	}

	storeRoom := ""
	if scope == protocol.EventScopeRoom {
		storeRoom = opts.roomCode
	}

	b.mu.Lock()
	b.pruneExpiredLocked(now)

	if req.DeleteRetained {
		rKey := retainStoreKey{
			scope:     scope,
			roomCode:  storeRoom,
			topic:     req.Topic,
			retainKey: req.RetainKey,
		}
		if existing, exists := b.retained[rKey]; exists {
			if !opts.isSystem && !opts.isBot && !opts.isHost && existing.ownerPeerID != 0 && existing.ownerPeerID != opts.ownerPeerID {
				b.mu.Unlock()
				return protocol.EventMessage{}, 0, fmt.Errorf("%w: cannot delete retained event owned by another peer", errEventForbidden)
			}
			delete(b.retained, rKey)
		}
		msg.Deleted = true
	} else if req.RetainKey != "" {
		ttlSec := req.TTLSec
		if ttlSec <= 0 {
			ttlSec = protocol.DefaultEventTTLSec
		}
		if ttlSec > protocol.MaxEventTTLSec {
			ttlSec = protocol.MaxEventTTLSec
		}
		msg.TTLSec = ttlSec

		rKey := retainStoreKey{
			scope:     scope,
			roomCode:  storeRoom,
			topic:     req.Topic,
			retainKey: req.RetainKey,
		}
		existing, exists := b.retained[rKey]
		if exists {
			if !opts.isSystem && !opts.isBot && !opts.isHost && existing.ownerPeerID != 0 && existing.ownerPeerID != opts.ownerPeerID {
				b.mu.Unlock()
				return protocol.EventMessage{}, 0, fmt.Errorf("%w: cannot overwrite retained event owned by another peer", errEventForbidden)
			}
		} else {
			limit := eventMaxRetainedLobby
			if scope == protocol.EventScopeRoom {
				limit = eventMaxRetainedPerRoom
			}
			for b.bucketCountLocked(scope, storeRoom) >= limit {
				b.evictOldestInBucketLocked(scope, storeRoom)
			}
		}
		b.retainedSeq++
		b.retained[rKey] = &retainedEvent{
			key:         rKey,
			msg:         cloneEventMessage(msg),
			ownerPeerID: opts.ownerPeerID,
			ownerClient: opts.ownerClient,
			roomID:      opts.roomID,
			expiresAt:   now.Add(time.Duration(ttlSec) * time.Second),
			updatedAt:   now,
			seq:         b.retainedSeq,
		}
	}

	targets := b.matchingTargetsLocked(scope, opts.roomCode, msg.Topic)
	b.mu.Unlock()

	delivered := deliverEventMessage(targets, msg)
	return msg, delivered, nil
}

func (b *eventBus) matchingTargetsLocked(scope protocol.EventScope, roomCode, topic string) []eventSink {
	if len(b.subscribers) == 0 {
		return nil
	}
	targets := make([]eventSink, 0, len(b.subscribers))
	for _, sub := range b.subscribers {
		if sub.matches(scope, roomCode, topic) {
			targets = append(targets, sub.sink)
		}
	}
	return targets
}

func deliverEventMessage(targets []eventSink, msg protocol.EventMessage) int {
	if len(targets) == 0 {
		return 0
	}
	frame, err := protocol.MarshalEnvelope(protocol.MsgEventDeliver, msg)
	if err != nil {
		return 0
	}
	delivered := 0
	for _, sink := range targets {
		if err := sink.sendRaw(frame); err == nil {
			delivered++
		}
	}
	return delivered
}

func (b *eventBus) ClearRetainedByPeer(roomCode string, peerID uint64) {
	if peerID == 0 {
		return
	}
	now := time.Now()
	type deletionBroadcast struct {
		msg     protocol.EventMessage
		targets []eventSink
	}
	var toBroadcast []deletionBroadcast

	b.mu.Lock()
	b.pruneExpiredLocked(now)
	for k, entry := range b.retained {
		if entry.ownerPeerID != peerID {
			continue
		}
		if k.scope == protocol.EventScopeRoom && roomCode != "" && k.roomCode != roomCode {
			continue
		}
		delete(b.retained, k)
		delMsg := protocol.EventMessage{
			EventID:     newEventID(),
			Topic:       entry.msg.Topic,
			Scope:       entry.msg.Scope,
			RoomCode:    entry.msg.RoomCode,
			Source:      entry.msg.Source,
			RetainKey:   entry.msg.RetainKey,
			TimestampMs: now.UnixMilli(),
			Deleted:     true,
		}
		toBroadcast = append(toBroadcast, deletionBroadcast{
			msg:     delMsg,
			targets: b.matchingTargetsLocked(delMsg.Scope, delMsg.RoomCode, delMsg.Topic),
		})
	}
	b.mu.Unlock()

	for _, d := range toBroadcast {
		deliverEventMessage(d.targets, d.msg)
	}
}

func (b *eventBus) ClearRetainedByRoom(roomCode string, roomID uint64, evictedPeerIDs []uint64) {
	if roomCode == "" {
		return
	}
	evictSet := make(map[uint64]struct{}, len(evictedPeerIDs))
	for _, pid := range evictedPeerIDs {
		if pid != 0 {
			evictSet[pid] = struct{}{}
		}
	}

	now := time.Now()
	type deletionBroadcast struct {
		msg     protocol.EventMessage
		targets []eventSink
	}
	var toBroadcast []deletionBroadcast

	b.mu.Lock()
	b.pruneExpiredLocked(now)
	for k, entry := range b.retained {
		matchRoom := k.scope == protocol.EventScopeRoom && k.roomCode == roomCode &&
			(roomID == 0 || entry.roomID == 0 || entry.roomID == roomID)
		_, matchEvictedLobby := evictSet[entry.ownerPeerID]
		if !matchRoom && !(k.scope == protocol.EventScopeLobby && matchEvictedLobby) {
			continue
		}
		delete(b.retained, k)
		delMsg := protocol.EventMessage{
			EventID:     newEventID(),
			Topic:       entry.msg.Topic,
			Scope:       entry.msg.Scope,
			RoomCode:    entry.msg.RoomCode,
			Source:      entry.msg.Source,
			RetainKey:   entry.msg.RetainKey,
			TimestampMs: now.UnixMilli(),
			Deleted:     true,
		}
		toBroadcast = append(toBroadcast, deletionBroadcast{
			msg:     delMsg,
			targets: b.matchingTargetsLocked(delMsg.Scope, delMsg.RoomCode, delMsg.Topic),
		})
	}
	b.mu.Unlock()

	for _, d := range toBroadcast {
		deliverEventMessage(d.targets, d.msg)
	}
}

// ClearRetainedByClient removes lobby retained events owned by a disconnected
// signaling client that was not associated with a room peerID.
func (b *eventBus) ClearRetainedByClient(sink eventSink) {
	if sink == nil {
		return
	}
	now := time.Now()
	type deletionBroadcast struct {
		msg     protocol.EventMessage
		targets []eventSink
	}
	var toBroadcast []deletionBroadcast

	b.mu.Lock()
	b.pruneExpiredLocked(now)
	for k, entry := range b.retained {
		if entry.ownerClient != sink || entry.ownerPeerID != 0 {
			continue
		}
		delete(b.retained, k)
		delMsg := protocol.EventMessage{
			EventID:     newEventID(),
			Topic:       entry.msg.Topic,
			Scope:       entry.msg.Scope,
			RoomCode:    entry.msg.RoomCode,
			Source:      entry.msg.Source,
			RetainKey:   entry.msg.RetainKey,
			TimestampMs: now.UnixMilli(),
			Deleted:     true,
		}
		toBroadcast = append(toBroadcast, deletionBroadcast{
			msg:     delMsg,
			targets: b.matchingTargetsLocked(delMsg.Scope, delMsg.RoomCode, delMsg.Topic),
		})
	}
	b.mu.Unlock()

	for _, d := range toBroadcast {
		deliverEventMessage(d.targets, d.msg)
	}
}

func (b *eventBus) Stats() (activeSubscribers int, retainedEvents int) {
	b.mu.Lock()
	b.pruneExpiredLocked(time.Now())
	activeSubscribers = len(b.subscribers)
	retainedEvents = len(b.retained)
	b.mu.Unlock()
	return activeSubscribers, retainedEvents
}

// --- Server Integration Helpers & Handlers ---

func (s *Server) emitSystemEvent(topic string, scope protocol.EventScope, roomCode string, payload any) {
	if s.events == nil {
		return
	}
	var raw json.RawMessage
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			log.Printf("[events] failed to marshal system event %s: %v", topic, err)
			return
		}
		raw = b
	}
	_, _, _ = s.events.Publish(eventPublishOptions{
		req: protocol.EventPublishRequest{
			Topic:   topic,
			Scope:   scope,
			Payload: raw,
		},
		scope:    scope,
		roomCode: roomCode,
		source: protocol.EventSource{
			Kind:    "system",
			AppID:   "lanparty-server",
			AppName: "LANParty Server",
		},
		isSystem: true,
	})
}

func validateAppFields(appID, appName string) (string, string, error) {
	appID = strings.TrimSpace(appID)
	appName = strings.TrimSpace(appName)
	if len(appID) > protocol.MaxEventAppFieldLen {
		return "", "", fmt.Errorf("app_id exceeds %d bytes", protocol.MaxEventAppFieldLen)
	}
	if len(appName) > protocol.MaxEventAppFieldLen {
		return "", "", fmt.Errorf("app_name exceeds %d bytes", protocol.MaxEventAppFieldLen)
	}
	return appID, appName, nil
}

func eventErrorCode(err error) string {
	switch {
	case errors.Is(err, errEventPayloadTooLarge):
		return "payload_too_large"
	case errors.Is(err, errEventRateLimited):
		return "rate_limited"
	case errors.Is(err, errEventForbidden):
		return "forbidden"
	case errors.Is(err, errEventInvalid):
		return "invalid_input"
	default:
		return errorCodeFor(err)
	}
}

func (s *Server) onEventPublish(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.EventPublishRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	if !client.eventLimiter.allow(time.Now()) {
		client.sendError("rate_limited", errEventRateLimited.Error())
		return
	}
	appID, appName, err := validateAppFields(req.AppID, req.AppName)
	if err != nil {
		client.sendError("invalid_input", err.Error())
		return
	}

	scope := req.Scope
	if scope == "" {
		scope = protocol.EventScopeRoom
	}
	if err := protocol.ValidateEventScope(scope); err != nil {
		client.sendError("invalid_input", err.Error())
		return
	}

	roomCode, peerID, _, _ := client.roomIdentity()
	var member *Member
	if roomCode != "" && peerID != 0 {
		if m, ok := s.lobby.MemberSnapshot(roomCode, peerID); ok {
			member = m
		}
	}

	targetRoom := ""
	var roomID uint64
	isHost := false
	switch scope {
	case protocol.EventScopeRoom:
		if member == nil {
			client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
			return
		}
		if req.RoomCode != "" && strings.TrimSpace(req.RoomCode) != roomCode {
			client.sendError("forbidden", "cannot publish room events to a different room")
			return
		}
		targetRoom = roomCode
		roomID = member.RoomID
		isHost = member.Role == protocol.RoleHost
	case protocol.EventScopeLobby:
		if s.cfg.DisableLobbyEventPublish {
			client.sendError("forbidden", "lobby event publishing is disabled")
			return
		}
		if !client.isAuthed() {
			if err := s.lobby.Authorize(""); err != nil {
				client.sendError(errorCodeFor(err), err.Error())
				return
			}
		}
	}

	source := protocol.EventSource{
		Kind:    "agent",
		AppID:   appID,
		AppName: appName,
	}
	if appID != "" {
		source.Kind = "client_sdk"
	}
	var ownerPeerID uint64
	if member != nil {
		// Always stamp authoritative identity from the Lobby peer record to prevent spoofing.
		source.PeerID = member.PeerID
		source.PlayerName = member.PlayerName
		source.VirtualIP = member.VirtualIP
		ownerPeerID = member.PeerID
	}

	_, _, err = s.events.Publish(eventPublishOptions{
		req:         req,
		scope:       scope,
		roomCode:    targetRoom,
		roomID:      roomID,
		source:      source,
		ownerPeerID: ownerPeerID,
		ownerClient: client,
		isHost:      isHost,
	})
	if err != nil {
		client.sendError(eventErrorCode(err), err.Error())
	}
}

func (s *Server) onEventSubscribe(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.EventSubscribeRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	scope := req.Scope
	if scope == "" {
		scope = protocol.EventScopeRoom
	}
	if err := protocol.ValidateEventScope(scope); err != nil {
		client.sendError("invalid_input", err.Error())
		return
	}

	targetRoom := ""
	switch scope {
	case protocol.EventScopeRoom:
		roomCode, peerID, _, _ := client.roomIdentity()
		if roomCode == "" || peerID == 0 {
			client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
			return
		}
		if _, ok := s.lobby.MemberSnapshot(roomCode, peerID); !ok {
			client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
			return
		}
		if req.RoomCode != "" && strings.TrimSpace(req.RoomCode) != roomCode {
			client.sendError("forbidden", "cannot subscribe to another room")
			return
		}
		targetRoom = roomCode
	case protocol.EventScopeLobby:
		if !client.isAuthed() {
			if err := s.lobby.Authorize(""); err != nil {
				client.sendError(errorCodeFor(err), err.Error())
				return
			}
		}
	}

	if err := s.events.Subscribe(client, nil, scope, targetRoom, req.Topics); err != nil {
		client.sendError("invalid_input", err.Error())
		return
	}
	if req.IncludeRetained {
		retained := s.events.RetainedSnapshot(scope, targetRoom, req.Topics, nil)
		_ = client.send(protocol.MsgEventRetained, protocol.EventRetainedSnapshot{
			Scope:    scope,
			RoomCode: targetRoom,
			Events:   retained,
		})
	}
}

func (s *Server) onEventUnsubscribe(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.EventUnsubscribeRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	if req.Scope != "" {
		if err := protocol.ValidateEventScope(req.Scope); err != nil {
			client.sendError("invalid_input", err.Error())
			return
		}
	}
	s.events.Unsubscribe(client, req.Scope, req.Topics)
}

func (s *Server) onEventAck(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.EventAck](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, peerID, _, _ := client.roomIdentity()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	member, ok := s.lobby.MemberSnapshot(roomCode, peerID)
	if !ok {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	req.EventID = strings.TrimSpace(req.EventID)
	req.Status = strings.TrimSpace(req.Status)
	req.Message = strings.TrimSpace(req.Message)
	if req.EventID == "" || req.Status == "" {
		client.sendError("invalid_input", "event_id and status are required")
		return
	}
	if len(req.EventID) > 128 || len(req.Status) > 32 || len(req.Message) > 256 {
		client.sendError("invalid_input", "event_ack field exceeds maximum length")
		return
	}
	if req.TargetPeerID == 0 || req.TargetPeerID == peerID {
		client.sendError("invalid_input", "invalid target_peer_id")
		return
	}
	target := s.hub.memberInRoomID(roomCode, member.RoomID, req.TargetPeerID)
	if target == nil {
		client.sendError(errorCodeFor(ErrPeerNotFound), ErrPeerNotFound.Error())
		return
	}
	// Stamp authoritative sender identity from Lobby peer record.
	req.FromPeerID = member.PeerID
	req.FromName = member.PlayerName
	_ = target.send(protocol.MsgEventAck, req)
}

// --- Remote App/Bot HTTP & WebSocket Endpoints ---

func parseBearerToken(headerVal string) (token string, present bool) {
	headerVal = strings.TrimSpace(headerVal)
	if headerVal == "" {
		return "", false
	}
	if len(headerVal) < 7 || !strings.EqualFold(headerVal[:7], "Bearer ") {
		return "", true
	}
	return strings.TrimSpace(headerVal[7:]), true
}

func (s *Server) authenticateEventBearer(r *http.Request) (tok EventTokenConfig, tokenIdx int, headerPresent bool, ok bool) {
	raw, present := parseBearerToken(r.Header.Get("Authorization"))
	if !present {
		return EventTokenConfig{}, -1, false, false
	}
	if raw == "" {
		return EventTokenConfig{}, -1, true, false
	}
	tok, idx, valid := s.events.authenticateToken(raw)
	return tok, idx, true, valid
}

func writeJSONError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(protocol.ErrorPayload{
		Code:    code,
		Message: msg,
	})
}

func (s *Server) handleEventPublishHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required")
		return
	}
	tok, tokenIdx, _, ok := s.authenticateEventBearer(r)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized", "invalid or missing bearer token")
		return
	}
	if !s.events.allowHTTPPublish(tokenIdx, time.Now()) {
		writeJSONError(w, http.StatusTooManyRequests, "rate_limited", errEventRateLimited.Error())
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, eventHTTPMaxBodyBytes)
	var req protocol.EventPublishRequest
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(&req); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "payload_too_large", errEventPayloadTooLarge.Error())
			return
		}
		writeJSONError(w, http.StatusBadRequest, "bad_payload", err.Error())
		return
	}

	scope := req.Scope
	req.RoomCode = strings.TrimSpace(req.RoomCode)
	if scope == "" {
		if req.RoomCode != "" {
			scope = protocol.EventScopeRoom
		} else {
			scope = protocol.EventScopeLobby
		}
	}
	if err := protocol.ValidateEventScope(scope); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_input", err.Error())
		return
	}
	if err := protocol.ValidateEventTopic(req.Topic); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_input", err.Error())
		return
	}
	if protocol.IsSystemTopic(req.Topic) {
		writeJSONError(w, http.StatusForbidden, "forbidden", "clients cannot publish to system.* topics")
		return
	}
	if scope == protocol.EventScopeRoom && req.RoomCode == "" {
		writeJSONError(w, http.StatusBadRequest, "invalid_input", "room_code is required for room scope")
		return
	}
	if !tok.canPublish(req.Topic) {
		writeJSONError(w, http.StatusForbidden, "forbidden", "token lacks publish scope for topic")
		return
	}
	if !tok.canAccessRoom(scope, req.RoomCode) {
		writeJSONError(w, http.StatusForbidden, "forbidden", "token not allowed for target room or scope")
		return
	}

	targetRoom := ""
	if scope == protocol.EventScopeRoom {
		targetRoom = req.RoomCode
	}
	source := protocol.EventSource{
		Kind:    "bot",
		AppID:   tok.AppID,
		AppName: tok.AppName,
	}

	msg, delivered, err := s.events.Publish(eventPublishOptions{
		req:      req,
		scope:    scope,
		roomCode: targetRoom,
		source:   source,
		isBot:    true,
	})
	if err != nil {
		status := http.StatusBadRequest
		switch {
		case errors.Is(err, errEventPayloadTooLarge):
			status = http.StatusRequestEntityTooLarge
		case errors.Is(err, errEventForbidden):
			status = http.StatusForbidden
		case errors.Is(err, errEventRateLimited):
			status = http.StatusTooManyRequests
		}
		writeJSONError(w, status, eventErrorCode(err), err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"event_id":  msg.EventID,
		"delivered": delivered,
	})
}

func (s *Server) handleEventsWS(w http.ResponseWriter, r *http.Request) {
	tok, _, _, ok := s.authenticateEventBearer(r)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized", "invalid or missing bearer token")
		return
	}
	if s.cfg.MaxWSConns > 0 {
		if cur := s.activeWS.Add(1); int(cur) > s.cfg.MaxWSConns {
			s.activeWS.Add(-1)
			http.Error(w, "too many websocket connections", http.StatusServiceUnavailable)
			return
		}
		defer s.activeWS.Add(-1)
	}

	conn, err := eventWSUpgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[events-ws] upgrade failed: %v", err)
		return
	}

	client := newEventWSClient(conn, tok)
	s.events.trackWS(client)
	defer func() {
		s.events.untrackWS(client)
		s.events.UnsubscribeAll(client)
		client.close()
	}()

	conn.SetReadLimit(64 * 1024)
	_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(wsPongWait))
	})

	go client.writePump()

	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			if !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				log.Printf("[events-ws] read closed app=%s: %v", tok.AppID, err)
			}
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))

		var env protocol.Envelope
		if err := json.Unmarshal(raw, &env); err != nil {
			client.sendError("invalid_json", "malformed signaling envelope")
			continue
		}

		switch env.Type {
		case protocol.MsgPing:
			_ = client.send(protocol.MsgPong, nil)
		case protocol.MsgEventSubscribe:
			s.onBotEventSubscribe(client, env)
		case protocol.MsgEventUnsubscribe:
			s.onBotEventUnsubscribe(client, env)
		case protocol.MsgEventPublish:
			s.onBotEventPublish(client, env)
		default:
			client.sendError("unsupported_type", "unsupported event websocket message type")
		}
	}
}

func (s *Server) onBotEventSubscribe(client *eventWSClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.EventSubscribeRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	req.RoomCode = strings.TrimSpace(req.RoomCode)
	scope := req.Scope
	if scope == "" {
		if req.RoomCode != "" {
			scope = protocol.EventScopeRoom
		} else {
			scope = protocol.EventScopeLobby
		}
	}
	if err := protocol.ValidateEventScope(scope); err != nil {
		client.sendError("invalid_input", err.Error())
		return
	}
	if len(req.Topics) == 0 {
		client.sendError("invalid_input", "at least one topic pattern is required")
		return
	}
	if scope == protocol.EventScopeRoom && req.RoomCode == "" {
		client.sendError("invalid_input", "room_code is required for room scope")
		return
	}
	if !client.token.canAccessRoom(scope, req.RoomCode) {
		client.sendError("forbidden", "token not allowed for target room or scope")
		return
	}
	for _, pat := range req.Topics {
		if err := protocol.ValidateTopicPattern(pat); err != nil {
			client.sendError("invalid_input", err.Error())
			return
		}
		if !client.token.canSubscribePattern(pat) {
			client.sendError("forbidden", fmt.Sprintf("token lacks subscribe scope for pattern %q", pat))
			return
		}
	}

	targetRoom := ""
	if scope == protocol.EventScopeRoom {
		targetRoom = req.RoomCode
	}
	if err := s.events.Subscribe(client, &client.token, scope, targetRoom, req.Topics); err != nil {
		client.sendError("invalid_input", err.Error())
		return
	}
	if req.IncludeRetained {
		retained := s.events.RetainedSnapshot(scope, targetRoom, req.Topics, &client.token)
		_ = client.send(protocol.MsgEventRetained, protocol.EventRetainedSnapshot{
			Scope:    scope,
			RoomCode: targetRoom,
			Events:   retained,
		})
	}
}

func (s *Server) onBotEventUnsubscribe(client *eventWSClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.EventUnsubscribeRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	if req.Scope != "" {
		if err := protocol.ValidateEventScope(req.Scope); err != nil {
			client.sendError("invalid_input", err.Error())
			return
		}
	}
	s.events.Unsubscribe(client, req.Scope, req.Topics)
}

func (s *Server) onBotEventPublish(client *eventWSClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.EventPublishRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	if !client.limiter.allow(time.Now()) {
		client.sendError("rate_limited", errEventRateLimited.Error())
		return
	}
	req.RoomCode = strings.TrimSpace(req.RoomCode)
	scope := req.Scope
	if scope == "" {
		if req.RoomCode != "" {
			scope = protocol.EventScopeRoom
		} else {
			scope = protocol.EventScopeLobby
		}
	}
	if err := protocol.ValidateEventScope(scope); err != nil {
		client.sendError("invalid_input", err.Error())
		return
	}
	if err := protocol.ValidateEventTopic(req.Topic); err != nil {
		client.sendError("invalid_input", err.Error())
		return
	}
	if protocol.IsSystemTopic(req.Topic) {
		client.sendError("forbidden", "clients cannot publish to system.* topics")
		return
	}
	if scope == protocol.EventScopeRoom && req.RoomCode == "" {
		client.sendError("invalid_input", "room_code is required for room scope")
		return
	}
	if !client.token.canPublish(req.Topic) {
		client.sendError("forbidden", "token lacks publish scope for topic")
		return
	}
	if !client.token.canAccessRoom(scope, req.RoomCode) {
		client.sendError("forbidden", "token not allowed for target room or scope")
		return
	}

	targetRoom := ""
	if scope == protocol.EventScopeRoom {
		targetRoom = req.RoomCode
	}
	source := protocol.EventSource{
		Kind:    "bot",
		AppID:   client.token.AppID,
		AppName: client.token.AppName,
	}
	_, _, err = s.events.Publish(eventPublishOptions{
		req:      req,
		scope:    scope,
		roomCode: targetRoom,
		source:   source,
		isBot:    true,
	})
	if err != nil {
		client.sendError(eventErrorCode(err), err.Error())
	}
}
