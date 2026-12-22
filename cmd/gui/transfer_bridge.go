package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"github.com/ljyloi/lanparty/internal/agent/shortcut"
	"github.com/ljyloi/lanparty/internal/agent/transfer"
	"github.com/ljyloi/lanparty/pkg/protocol"
	wailsruntime "github.com/wailsapp/wails/v2/pkg/runtime"
)

// ShelfItemView is a JS-safe DTO for protocol.ShelfItem with stringified uint64 peer ID
// (preventing IEEE-754 53-bit precision loss in WebView2 JSON deserialization).
type ShelfItemView struct {
	ShareID     string `json:"share_id"`
	OwnerPeerID string `json:"owner_peer_id"`
	OwnerName   string `json:"owner_name"`
	OwnerIP     string `json:"owner_virtual_ip"`
	Name        string `json:"name"`
	Kind        string `json:"kind"`
	Category    string `json:"category,omitempty"`
	Note        string `json:"note,omitempty"`
	TotalBytes  int64  `json:"total_bytes"`
	FileCount   int    `json:"file_count"`
	RootHash    string `json:"root_hash"`
	RequireAck  bool   `json:"require_ack,omitempty"`
	OwnerOnline bool   `json:"owner_online"`
	PublishedAt int64  `json:"published_at_ms"`
}

// TransferOfferView is a JS-safe DTO for protocol.TransferOffer with stringified uint64 peer IDs.
type TransferOfferView struct {
	TransferID string `json:"transfer_id"`
	FromPeerID string `json:"from_peer_id,omitempty"`
	FromName   string `json:"from_name,omitempty"`
	TargetID   string `json:"target_peer_id"`
	Name       string `json:"name"`
	Kind       string `json:"kind"`
	TotalBytes int64  `json:"total_bytes"`
	FileCount  int    `json:"file_count"`
	RootHash   string `json:"root_hash,omitempty"`
}

// ShelfPullRequestView is a JS-safe DTO for protocol.ShelfPullRequest with stringified uint64 peer IDs.
type ShelfPullRequestView struct {
	PullID      string `json:"pull_id"`
	ShareID     string `json:"share_id"`
	OwnerPeerID string `json:"owner_peer_id"`
	FromPeerID  string `json:"from_peer_id,omitempty"`
	FromName    string `json:"from_name,omitempty"`
}

func toShelfItemView(it protocol.ShelfItem) ShelfItemView {
	return ShelfItemView{
		ShareID:     it.ShareID,
		OwnerPeerID: strconv.FormatUint(it.OwnerPeerID, 10),
		OwnerName:   it.OwnerName,
		OwnerIP:     it.OwnerIP,
		Name:        it.Name,
		Kind:        it.Kind,
		Category:    it.Category,
		Note:        it.Note,
		TotalBytes:  it.TotalBytes,
		FileCount:   it.FileCount,
		RootHash:    it.RootHash,
		RequireAck:  it.RequireAck,
		OwnerOnline: it.OwnerOnline,
		PublishedAt: it.PublishedAt,
	}
}

func toShelfItemViews(items []protocol.ShelfItem) []ShelfItemView {
	out := make([]ShelfItemView, 0, len(items))
	for _, it := range items {
		out = append(out, toShelfItemView(it))
	}
	return out
}

func toTransferOfferView(o protocol.TransferOffer) TransferOfferView {
	fromStr := ""
	if o.FromPeerID != 0 {
		fromStr = strconv.FormatUint(o.FromPeerID, 10)
	}
	return TransferOfferView{
		TransferID: o.TransferID,
		FromPeerID: fromStr,
		FromName:   o.FromName,
		TargetID:   strconv.FormatUint(o.TargetID, 10),
		Name:       o.Name,
		Kind:       o.Kind,
		TotalBytes: o.TotalBytes,
		FileCount:  o.FileCount,
		RootHash:   o.RootHash,
	}
}

func toTransferOfferViews(list []protocol.TransferOffer) []TransferOfferView {
	out := make([]TransferOfferView, 0, len(list))
	for _, o := range list {
		out = append(out, toTransferOfferView(o))
	}
	return out
}

func toShelfPullRequestView(req protocol.ShelfPullRequest) ShelfPullRequestView {
	fromStr := ""
	if req.FromPeerID != 0 {
		fromStr = strconv.FormatUint(req.FromPeerID, 10)
	}
	return ShelfPullRequestView{
		PullID:      req.PullID,
		ShareID:     req.ShareID,
		OwnerPeerID: strconv.FormatUint(req.OwnerPeerID, 10),
		FromPeerID:  fromStr,
		FromName:    req.FromName,
	}
}

// ShelfStateView represents the room shared shelf state exposed to the Wails frontend.
type ShelfStateView struct {
	HostOnly bool            `json:"host_only"`
	Items    []ShelfItemView `json:"items"`
}

// ShortcutView represents an active on-demand Guest<->Guest /32 shortcut for Topology SVG rendering.
type ShortcutView struct {
	PeerID     string `json:"peer_id"`
	PlayerName string `json:"player_name,omitempty"`
	VirtualIP  string `json:"virtual_ip"`
	State      string `json:"state"`
	PathKind   string `json:"path_kind"`
	PathLabel  string `json:"path_label"`
	RTTMs      int64  `json:"rtt_ms"`
}

// DroppedPathInfo describes a local file or directory dropped onto the Wails window.
type DroppedPathInfo struct {
	Path  string `json:"path"`
	Name  string `json:"name"`
	IsDir bool   `json:"is_dir"`
	Size  int64  `json:"size"`
}

func (a *App) activeTransferCount() int {
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return 0
	}
	n := 0
	for _, tv := range tm.ActiveTransfers() {
		switch tv.State {
		case transfer.StatePending, transfer.StateProbing, transfer.StateTransferring:
			n++
		}
	}
	return n
}

func (a *App) handleNativeFileDrop(x, y int, paths []string) {
	cleaned := make([]string, 0, len(paths))
	for _, p := range paths {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if abs, err := filepath.Abs(p); err == nil {
			p = abs
		}
		cleaned = append(cleaned, p)
	}
	if len(cleaned) == 0 {
		return
	}
	a.emit("app:file-drop", map[string]any{
		"x":     x,
		"y":     y,
		"paths": cleaned,
	})
}

// InspectDropPath validates and inspects a dropped local file or folder path for UI preview.
func (a *App) InspectDropPath(rawPath string) (DroppedPathInfo, error) {
	p := strings.TrimSpace(rawPath)
	if p == "" {
		return DroppedPathInfo{}, errors.New("文件路径为空")
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return DroppedPathInfo{}, fmt.Errorf("解析路径失败: %w", err)
	}
	info, err := os.Stat(abs)
	if err != nil {
		return DroppedPathInfo{}, fmt.Errorf("无法读取文件或目录: %w", err)
	}
	name := filepath.Base(abs)
	if name == "" || name == "." || name == string(filepath.Separator) {
		name = abs
	}
	size := info.Size()
	if info.IsDir() {
		size = 0
	}
	return DroppedPathInfo{
		Path:  abs,
		Name:  name,
		IsDir: info.IsDir(),
		Size:  size,
	}, nil
}

func (a *App) dialogContext() context.Context {
	a.mu.Lock()
	ctx := a.ctx
	a.mu.Unlock()
	return ctx
}

func (a *App) transferParentContext() context.Context {
	a.mu.Lock()
	ctx := a.runCtx
	if ctx == nil {
		ctx = a.ctx
	}
	a.mu.Unlock()
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// PickFileOrDir opens a native OS file or directory picker dialog.
func (a *App) PickFileOrDir(isDir bool) (string, error) {
	ctx := a.dialogContext()
	if ctx == nil {
		return "", errors.New("GUI 上下文未就绪")
	}
	if isDir {
		return wailsruntime.OpenDirectoryDialog(ctx, wailsruntime.OpenDialogOptions{
			Title: "选择要分享的游戏目录或文件夹",
		})
	}
	return wailsruntime.OpenFileDialog(ctx, wailsruntime.OpenDialogOptions{
		Title: "选择要发送或上架的文件",
	})
}

// PickSaveDirectory opens a native OS directory picker for saving incoming files or syncing Mods.
func (a *App) PickSaveDirectory() (string, error) {
	ctx := a.dialogContext()
	if ctx == nil {
		return "", errors.New("GUI 上下文未就绪")
	}
	return wailsruntime.OpenDirectoryDialog(ctx, wailsruntime.OpenDialogOptions{
		Title: "选择保存 / 增量同步目标目录",
	})
}

// DefaultDownloadDir returns a sensible default download directory (~/Downloads/LANParty).
func (a *App) DefaultDownloadDir() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return "."
	}
	return filepath.Join(home, "Downloads", "LANParty")
}

// SendFileToPeer initiates a direct 1-to-1 file or directory transfer offer to a room member.
func (a *App) SendFileToPeer(peerIDStr, localPath string) (string, error) {
	pid, err := strconv.ParseUint(strings.TrimSpace(peerIDStr), 10, 64)
	if err != nil {
		return "", fmt.Errorf("无效成员 ID: %w", err)
	}
	localPath = strings.TrimSpace(localPath)
	if localPath == "" {
		return "", errors.New("请先选择文件或文件夹")
	}
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return "", errors.New("请先加入游戏房间后再发送文件")
	}
	ctx, cancel := context.WithCancel(a.transferParentContext())
	defer cancel()
	id, err := tm.SendToPeer(ctx, pid, localPath)
	if err != nil {
		return "", err
	}
	a.emit("transfer:list", tm.ActiveTransfers())
	return id, nil
}

// RespondTransferOffer accepts or rejects a pending direct 1-to-1 transfer offer.
func (a *App) RespondTransferOffer(transferID string, accept bool, saveDir string, incrementalSync bool) error {
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return errors.New("当前未在游戏房间中")
	}
	if !accept {
		err := tm.RejectOffer(transferID, "对方拒绝接收")
		a.emit("transfer:offers", toTransferOfferViews(tm.PendingOffers()))
		return err
	}
	saveDir = strings.TrimSpace(saveDir)
	if saveDir == "" {
		saveDir = a.DefaultDownloadDir()
	}
	if err := os.MkdirAll(saveDir, 0o755); err != nil {
		return fmt.Errorf("创建保存目录失败: %w", err)
	}
	var err error
	if incrementalSync {
		err = tm.AcceptOfferIncremental(transferID, saveDir, true)
	} else {
		err = tm.AcceptOffer(transferID, saveDir)
	}
	if err != nil {
		return err
	}
	a.emit("transfer:offers", toTransferOfferViews(tm.PendingOffers()))
	a.emit("transfer:list", tm.ActiveTransfers())
	return nil
}

// PublishToShelf scans a local file or game directory and publishes its metadata to the room shared shelf.
func (a *App) PublishToShelf(localPath, category, note string, requireAck bool) (ShelfItemView, error) {
	localPath = strings.TrimSpace(localPath)
	if localPath == "" {
		return ShelfItemView{}, errors.New("请先选择要上架的文件或游戏文件夹")
	}
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return ShelfItemView{}, errors.New("请先进入游戏房间后再上架文件")
	}
	ctx, cancel := context.WithCancel(a.transferParentContext())
	defer cancel()
	item, err := tm.PublishToShelf(ctx, localPath, category, note, requireAck)
	if err != nil {
		return ShelfItemView{}, err
	}
	a.emit("agent:log", LogEvent{
		Tag:     "shelf",
		Message: fmt.Sprintf("已上架到房间共享架：%s (%d 个文件)", item.Name, item.FileCount),
	})
	return toShelfItemView(item), nil
}

// UnpublishFromShelf removes a shared item from the room shelf.
func (a *App) UnpublishFromShelf(shareID string) error {
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return errors.New("当前未在游戏房间中")
	}
	return tm.UnpublishFromShelf(shareID)
}

// SetShelfHostOnly lets the room host toggle whether only the host can publish to the room shelf.
func (a *App) SetShelfHostOnly(hostOnly bool) error {
	a.mu.Lock()
	sig := a.agentSig
	isHost := a.localRole == protocol.RoleHost
	a.mu.Unlock()
	if sig == nil {
		return errors.New("当前未连接到房间信令")
	}
	if !isHost {
		return errors.New("仅房主可修改共享架权限")
	}
	return sig.Send(protocol.MsgShelfSetPolicy, protocol.ShelfSetPolicyRequest{HostOnly: hostOnly})
}

// ListShelf returns the current room shared shelf items and policy.
func (a *App) ListShelf() ShelfStateView {
	a.mu.Lock()
	tm := a.transferMgr
	hostOnly := a.shelfHostOnly
	a.mu.Unlock()
	if tm == nil {
		return ShelfStateView{Items: []ShelfItemView{}}
	}
	return ShelfStateView{
		HostOnly: hostOnly,
		Items:    toShelfItemViews(tm.ListShelf()),
	}
}

// DownloadFromShelf downloads or incrementally syncs a shared shelf item into saveDir.
func (a *App) DownloadFromShelf(shareID, saveDir string, incrementalSync bool) (string, error) {
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return "", errors.New("请先进入游戏房间")
	}
	saveDir = strings.TrimSpace(saveDir)
	if saveDir == "" {
		saveDir = a.DefaultDownloadDir()
	}
	if err := os.MkdirAll(saveDir, 0o755); err != nil {
		return "", fmt.Errorf("创建保存目录失败: %w", err)
	}
	id, err := tm.DownloadFromShelf(shareID, saveDir, incrementalSync)
	if err != nil {
		return "", err
	}
	a.emit("transfer:list", tm.ActiveTransfers())
	return id, nil
}

// RespondShelfPull allows or denies a pending shelf pull request when RequireAck is enabled.
func (a *App) RespondShelfPull(pullID string, allow bool) error {
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return errors.New("当前未在游戏房间中")
	}
	reason := ""
	if !allow {
		reason = "分享者拒绝了本次下载请求"
	}
	return tm.RespondShelfPull(pullID, allow, reason)
}

// PauseTransfer pauses an active transfer (keeping .lp-part/.lp-state for instant resume).
func (a *App) PauseTransfer(transferID string) error {
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return errors.New("当前未在游戏房间中")
	}
	err := tm.PauseTransfer(transferID)
	a.emit("transfer:list", tm.ActiveTransfers())
	return err
}

// ResumeTransfer resumes a paused receive transfer from its saved checkpoint.
func (a *App) ResumeTransfer(transferID string) error {
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return errors.New("当前未在游戏房间中")
	}
	err := tm.ResumeTransfer(transferID)
	a.emit("transfer:list", tm.ActiveTransfers())
	return err
}

// CancelTransfer cancels an active transfer and notifies the remote peer.
func (a *App) CancelTransfer(transferID string) error {
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return errors.New("当前未在游戏房间中")
	}
	err := tm.CancelTransfer(transferID)
	a.emit("transfer:list", tm.ActiveTransfers())
	return err
}

// ClearCompletedTransfers prunes all completed, canceled, and failed transfers from the queue.
func (a *App) ClearCompletedTransfers() error {
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return errors.New("当前未在游戏房间中")
	}
	tm.ClearCompleted()
	a.emit("transfer:list", tm.ActiveTransfers())
	return nil
}

// OpenTransferFolder opens the destination directory of a receive transfer in the OS file manager.
func (a *App) OpenTransferFolder(transferID string) error {
	transferID = strings.TrimSpace(transferID)
	if transferID == "" {
		return errors.New("无效传输任务 ID")
	}
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return errors.New("当前未在游戏房间中")
	}
	view, ok := tm.GetTransfer(transferID)
	if !ok {
		return errors.New("未找到对应的传输记录")
	}
	dir := strings.TrimSpace(view.DestDir)
	if dir == "" {
		return errors.New("该传输任务没有可打开的本地保存目录")
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return fmt.Errorf("解析保存目录路径失败: %w", err)
	}
	info, err := os.Stat(absDir)
	if err != nil {
		return fmt.Errorf("保存目录不存在或无法访问: %w", err)
	}
	if !info.IsDir() {
		return errors.New("目标路径不是有效目录")
	}
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = exec.Command("explorer", absDir)
	case "darwin":
		cmd = exec.Command("open", absDir)
	default:
		cmd = exec.Command("xdg-open", absDir)
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("打开目录失败: %w", err)
	}
	go func() {
		_ = cmd.Wait()
	}()
	return nil
}

// ActiveShelfDownloads returns a map of ShareID -> active download count for shelf items.
func (a *App) ActiveShelfDownloads() map[string]int {
	counts := map[string]int{}
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return counts
	}
	for _, tv := range tm.ActiveTransfers() {
		if tv.ShareID == "" {
			continue
		}
		switch tv.State {
		case transfer.StatePending, transfer.StateProbing, transfer.StateTransferring:
			counts[tv.ShareID]++
		}
	}
	return counts
}

// SetTransferRateLimit updates transfer speed limit (in MB/s; <= 0 uses path policy defaults) and game-protect mode.
func (a *App) SetTransferRateLimit(maxMBps float64, gameProtect bool) {
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return
	}
	bytesPerSec := int64(maxMBps * 1024 * 1024)
	if bytesPerSec < 0 {
		bytesPerSec = 0
	}
	tm.SetRateLimit(bytesPerSec, gameProtect)
}

// ActiveTransfers returns all current and recent transfer progress snapshots.
func (a *App) ActiveTransfers() []transfer.TransferView {
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return []transfer.TransferView{}
	}
	list := tm.ActiveTransfers()
	if list == nil {
		return []transfer.TransferView{}
	}
	return list
}

// PendingTransferOffers returns direct 1-to-1 offers awaiting user acceptance.
func (a *App) PendingTransferOffers() []TransferOfferView {
	a.mu.Lock()
	tm := a.transferMgr
	a.mu.Unlock()
	if tm == nil {
		return []TransferOfferView{}
	}
	return toTransferOfferViews(tm.PendingOffers())
}

// ActiveShortcuts returns live Guest<->Guest on-demand /32 direct shortcuts for Topology SVG rendering.
func (a *App) ActiveShortcuts() []ShortcutView {
	a.mu.Lock()
	sm := a.shortcutMgr
	a.mu.Unlock()
	if sm == nil {
		return []ShortcutView{}
	}
	raw := sm.ActiveShortcuts()
	out := make([]ShortcutView, 0, len(raw))
	for _, s := range raw {
		out = append(out, toShortcutView(s))
	}
	return out
}

func toShortcutView(s shortcut.ShortcutInfo) ShortcutView {
	return ShortcutView{
		PeerID:     strconv.FormatUint(s.PeerID, 10),
		PlayerName: s.PlayerName,
		VirtualIP:  s.VirtualIP,
		State:      string(s.State),
		PathKind:   s.PathKind.String(),
		PathLabel:  s.PathLabel,
		RTTMs:      s.RTTMs,
	}
}
