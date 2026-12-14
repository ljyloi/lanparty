package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	audioplugin "github.com/ljyloi/lanparty/internal/agent/plugin/audio"
	wasiplugin "github.com/ljyloi/lanparty/internal/agent/plugin/wasi"
	"github.com/ljyloi/lanparty/internal/agent/sdkbridge"
	"github.com/ljyloi/lanparty/pkg/protocol"
	wailsruntime "github.com/wailsapp/wails/v2/pkg/runtime"
)

// SDKGatewayStatusView exposes the local loopback SDK gateway status and room events to the GUI.
type SDKGatewayStatusView struct {
	Enabled         bool                          `json:"enabled"`
	RequireConsent  bool                          `json:"require_consent"`
	HTTPBase        string                        `json:"http_base"`
	WSURL           string                        `json:"ws_url"`
	Token           string                        `json:"token"`
	DiscoveryPath   string                        `json:"discovery_path"`
	Apps            []sdkbridge.AuthorizedApp     `json:"apps"`
	PendingConsents []sdkbridge.AppConsentRequest `json:"pending_consents"`
	RetainedEvents  []protocol.EventMessage       `json:"retained_events"`
	RecentEvents    []protocol.EventMessage       `json:"recent_events"`
}

func lanpartyConfigDir() string {
	base, err := os.UserConfigDir()
	if err != nil || strings.TrimSpace(base) == "" {
		return filepath.Join(os.TempDir(), "lanparty")
	}
	return filepath.Join(base, "lanparty")
}

func (a *App) initPluginsAndSDK(configDir string) {
	if strings.TrimSpace(configDir) == "" {
		configDir = lanpartyConfigDir()
	}
	pluginsRoot := filepath.Join(configDir, "plugins")

	audioMgr, err := audioplugin.NewManager(pluginsRoot)
	if err != nil {
		a.emitLog("plugin", fmt.Sprintf("音频 Wasm 插件管理器初始化失败：%v", err))
	}
	wasiMgr, err := wasiplugin.NewManager(pluginsRoot)
	if err != nil {
		a.emitLog("plugin", fmt.Sprintf("WASI 工具沙箱初始化失败：%v", err))
	}

	gw, err := sdkbridge.NewGateway(sdkbridge.Config{
		ConfigDir:         configDir,
		RequireAppConsent: true, // Maximum security by default: interactive approval for unknown apps.
		StatusProvider:    a.buildSDKRoomStatus,
		OnConsentRequest: func(req sdkbridge.AppConsentRequest) {
			a.emit("sdk:consent", req)
		},
		OnAppsChanged: func(apps []sdkbridge.AuthorizedApp) {
			a.emit("sdk:apps", apps)
		},
		OnEvent: func(evt protocol.EventMessage) {
			a.emit("event:deliver", evt)
		},
		OnEventAck: func(ack protocol.EventAck) {
			a.emit("event:ack", ack)
		},
	})
	if err != nil {
		a.emitLog("sdk", fmt.Sprintf("本地 SDK 网关初始化失败：%v", err))
	} else if _, err := gw.Start(); err != nil {
		a.emitLog("sdk", fmt.Sprintf("本地 SDK 网关启动失败：%v", err))
		gw = nil
	}

	a.mu.Lock()
	a.pluginConfigDir = configDir
	a.audioPlugins = audioMgr
	a.wasiTools = wasiMgr
	a.sdkGW = gw
	a.mu.Unlock()
}

func (a *App) closePluginsAndSDK() {
	a.mu.Lock()
	gw := a.sdkGW
	a.sdkGW = nil
	a.mu.Unlock()
	if gw != nil {
		_ = gw.Close()
	}
}

func (a *App) buildSDKRoomStatus() sdkbridge.RoomStatusSnapshot {
	a.mu.Lock()
	st := a.status
	peerID := a.localPeerID
	role := a.localRole
	roster := append([]protocol.RoomMember(nil), a.roster...)
	tm := a.transferMgr
	a.mu.Unlock()

	snap := sdkbridge.RoomStatusSnapshot{
		Connected: st.Running,
		RoomCode:  st.RoomCode,
		Role:      role,
		PeerID:    peerID,
		VirtualIP: st.AssignedIP,
	}
	for _, m := range roster {
		if m.PeerID == peerID {
			snap.PlayerName = m.PlayerName
		}
		snap.Members = append(snap.Members, sdkbridge.StatusMember{
			PeerID:     m.PeerID,
			PlayerName: m.PlayerName,
			Role:       m.Role,
			VirtualIP:  m.VirtualIP,
			Online:     m.Online,
		})
	}
	if tm != nil {
		for _, it := range tm.ListShelf() {
			snap.Shelf = append(snap.Shelf, sdkbridge.StatusShelfEntry{
				ShareID:    it.ShareID,
				Name:       it.Name,
				Kind:       it.Kind,
				Category:   it.Category,
				OwnerName:  it.OwnerName,
				OwnerIP:    it.OwnerIP,
				TotalBytes: it.TotalBytes,
				FileCount:  it.FileCount,
				Online:     it.OwnerOnline,
			})
		}
	}
	return snap
}

func (a *App) emitLog(tag, message string) {
	a.emit("agent:log", LogEvent{Tag: tag, Message: message})
}

// =========================================================================
// Audio DSP Wasm Plugin Bindings (lp.audio.v1)
// =========================================================================

func (a *App) ListAudioPlugins() []audioplugin.PluginInfo {
	a.mu.Lock()
	mgr := a.audioPlugins
	a.mu.Unlock()
	if mgr == nil {
		return []audioplugin.PluginInfo{}
	}
	list := mgr.List()
	if list == nil {
		return []audioplugin.PluginInfo{}
	}
	return list
}

func (a *App) ActiveAudioPluginBundles() []audioplugin.PluginBundle {
	a.mu.Lock()
	mgr := a.audioPlugins
	a.mu.Unlock()
	if mgr == nil {
		return []audioplugin.PluginBundle{}
	}
	bundles := mgr.ActiveBundles()
	if bundles == nil {
		return []audioplugin.PluginBundle{}
	}
	return bundles
}

func (a *App) SetAudioPluginEnabled(id string, enabled bool) error {
	a.mu.Lock()
	mgr := a.audioPlugins
	a.mu.Unlock()
	if mgr == nil {
		return errors.New("音频插件管理器尚未初始化")
	}
	return mgr.SetEnabled(id, enabled)
}

func (a *App) SetAudioPluginParam(id string, paramID int32, value float64) error {
	a.mu.Lock()
	mgr := a.audioPlugins
	a.mu.Unlock()
	if mgr == nil {
		return errors.New("音频插件管理器尚未初始化")
	}
	return mgr.SetParam(id, paramID, value)
}

func (a *App) ImportAudioPluginZip() (*audioplugin.PluginInfo, error) {
	ctx := a.dialogContext()
	if ctx == nil {
		return nil, errors.New("窗口上下文未就绪")
	}
	zipPath, err := wailsruntime.OpenFileDialog(ctx, wailsruntime.OpenDialogOptions{
		Title: "选择音频 Wasm 插件包 (.zip)",
		Filters: []wailsruntime.FileFilter{
			{DisplayName: "LANParty 音频插件 (*.zip)", Pattern: "*.zip"},
		},
	})
	if err != nil || strings.TrimSpace(zipPath) == "" {
		return nil, err
	}
	a.mu.Lock()
	mgr := a.audioPlugins
	a.mu.Unlock()
	if mgr == nil {
		return nil, errors.New("音频插件管理器尚未初始化")
	}
	installCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	info, err := mgr.InstallZip(installCtx, zipPath)
	if err != nil {
		return nil, err
	}
	return &info, nil
}

func (a *App) UninstallAudioPlugin(id string) error {
	a.mu.Lock()
	mgr := a.audioPlugins
	a.mu.Unlock()
	if mgr == nil {
		return errors.New("音频插件管理器尚未初始化")
	}
	return mgr.Uninstall(id)
}

// =========================================================================
// WASI Tool Sandbox Bindings (lp.wasi.v1)
// =========================================================================

func (a *App) ListWASITools() []wasiplugin.PluginInfo {
	a.mu.Lock()
	mgr := a.wasiTools
	a.mu.Unlock()
	if mgr == nil {
		return []wasiplugin.PluginInfo{}
	}
	list := mgr.List()
	if list == nil {
		return []wasiplugin.PluginInfo{}
	}
	return list
}

func (a *App) SetWASIToolEnabled(id string, enabled bool) error {
	a.mu.Lock()
	mgr := a.wasiTools
	a.mu.Unlock()
	if mgr == nil {
		return errors.New("WASI 工具管理器尚未初始化")
	}
	return mgr.SetEnabled(id, enabled)
}

func (a *App) ImportWASIToolZip() (*wasiplugin.PluginInfo, error) {
	ctx := a.dialogContext()
	if ctx == nil {
		return nil, errors.New("窗口上下文未就绪")
	}
	zipPath, err := wailsruntime.OpenFileDialog(ctx, wailsruntime.OpenDialogOptions{
		Title: "选择 WASI 本地工具插件包 (.zip)",
		Filters: []wailsruntime.FileFilter{
			{DisplayName: "LANParty WASI 工具插件 (*.zip)", Pattern: "*.zip"},
		},
	})
	if err != nil || strings.TrimSpace(zipPath) == "" {
		return nil, err
	}
	a.mu.Lock()
	mgr := a.wasiTools
	a.mu.Unlock()
	if mgr == nil {
		return nil, errors.New("WASI 工具管理器尚未初始化")
	}
	info, err := mgr.InstallZip(zipPath)
	if err != nil {
		return nil, err
	}
	return &info, nil
}

func (a *App) UninstallWASITool(id string) error {
	a.mu.Lock()
	mgr := a.wasiTools
	a.mu.Unlock()
	if mgr == nil {
		return errors.New("WASI 工具管理器尚未初始化")
	}
	return mgr.Uninstall(id)
}

func (a *App) PickDirectory(title string) (string, error) {
	ctx := a.dialogContext()
	if ctx == nil {
		return "", errors.New("窗口上下文未就绪")
	}
	if strings.TrimSpace(title) == "" {
		title = "选择本地目录"
	}
	return wailsruntime.OpenDirectoryDialog(ctx, wailsruntime.OpenDialogOptions{
		Title: title,
	})
}

func (a *App) RunWASITool(pluginID, workspaceDir, trigger, paramsJSON string) (wasiplugin.ToolOutput, error) {
	a.mu.Lock()
	mgr := a.wasiTools
	st := a.status
	role := a.localRole
	a.mu.Unlock()
	if mgr == nil {
		return wasiplugin.ToolOutput{}, errors.New("WASI 工具管理器尚未初始化")
	}
	params := map[string]any{}
	if strings.TrimSpace(paramsJSON) != "" {
		if err := json.Unmarshal([]byte(paramsJSON), &params); err != nil {
			return wasiplugin.ToolOutput{}, fmt.Errorf("invalid params JSON: %w", err)
		}
	}
	if strings.TrimSpace(trigger) == "" {
		trigger = "manual"
	}
	input := wasiplugin.ToolInput{
		ABI:        wasiplugin.ABI,
		Trigger:    trigger,
		TargetKind: "none",
		Params:     params,
	}
	if strings.TrimSpace(workspaceDir) != "" {
		input.TargetKind = "directory"
	}
	if st.Running {
		input.Room = &wasiplugin.RoomContext{
			RoomCode:  st.RoomCode,
			Role:      string(role),
			VirtualIP: st.AssignedIP,
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	return mgr.Run(ctx, pluginID, workspaceDir, input)
}

// =========================================================================
// Local SDK Gateway & Event Bus Bindings (lp.event.v1)
// =========================================================================

func (a *App) SDKGatewayStatus() SDKGatewayStatusView {
	a.mu.Lock()
	gw := a.sdkGW
	cfgDir := a.pluginConfigDir
	a.mu.Unlock()
	view := SDKGatewayStatusView{
		Apps:            []sdkbridge.AuthorizedApp{},
		PendingConsents: []sdkbridge.AppConsentRequest{},
		RetainedEvents:  []protocol.EventMessage{},
		RecentEvents:    []protocol.EventMessage{},
	}
	if cfgDir != "" {
		view.DiscoveryPath = filepath.Join(cfgDir, sdkbridge.DiscoveryFileName)
	}
	if gw == nil {
		return view
	}
	info := gw.DiscoveryInfo()
	view.Enabled = gw.IsEnabled()
	view.RequireConsent = gw.RequireAppConsent()
	view.HTTPBase = info.HTTPBase
	view.WSURL = info.WSURL
	view.Token = info.Token
	if apps := gw.ListApps(); apps != nil {
		view.Apps = apps
	}
	if pending := gw.PendingConsents(); pending != nil {
		view.PendingConsents = pending
	}
	if retained := gw.RetainedEvents(); retained != nil {
		view.RetainedEvents = retained
	}
	if recent := gw.RecentEvents(); recent != nil {
		view.RecentEvents = recent
	}
	return view
}

func (a *App) SetSDKGatewayEnabled(enabled bool) error {
	a.mu.Lock()
	gw := a.sdkGW
	a.mu.Unlock()
	if gw == nil {
		return errors.New("本地 SDK 网关未初始化")
	}
	gw.SetEnabled(enabled)
	return nil
}

func (a *App) SetSDKRequireConsent(require bool) error {
	a.mu.Lock()
	gw := a.sdkGW
	a.mu.Unlock()
	if gw == nil {
		return errors.New("本地 SDK 网关未初始化")
	}
	gw.SetRequireAppConsent(require)
	return nil
}

func (a *App) ResolveSDKAppConsent(appID, decision string) error {
	a.mu.Lock()
	gw := a.sdkGW
	a.mu.Unlock()
	if gw == nil {
		return errors.New("本地 SDK 网关未初始化")
	}
	return gw.ResolveAppConsent(appID, sdkbridge.AppStatus(decision))
}

func (a *App) RevokeSDKApp(appID string) error {
	a.mu.Lock()
	gw := a.sdkGW
	a.mu.Unlock()
	if gw == nil {
		return errors.New("本地 SDK 网关未初始化")
	}
	gw.RevokeApp(appID)
	return nil
}

func (a *App) PublishRoomEvent(topic, retainKey, payloadJSON string, ttlSec int) error {
	a.mu.Lock()
	gw := a.sdkGW
	a.mu.Unlock()
	if gw == nil {
		return errors.New("本地 SDK 网关未初始化")
	}
	var raw json.RawMessage
	if strings.TrimSpace(payloadJSON) != "" {
		raw = json.RawMessage(payloadJSON)
	}
	return gw.PublishFromHost(protocol.EventPublishRequest{
		Topic:     strings.TrimSpace(topic),
		Scope:     protocol.EventScopeRoom,
		RetainKey: strings.TrimSpace(retainKey),
		TTLSec:    ttlSec,
		Payload:   raw,
	})
}

func (a *App) SendEventAck(eventID, targetPeerIDStr, status, message string) error {
	a.mu.Lock()
	gw := a.sdkGW
	a.mu.Unlock()
	if gw == nil {
		return errors.New("本地 SDK 网关未初始化")
	}
	var targetID uint64
	if strings.TrimSpace(targetPeerIDStr) != "" {
		id, err := strconv.ParseUint(strings.TrimSpace(targetPeerIDStr), 10, 64)
		if err != nil {
			return fmt.Errorf("invalid target peer id: %w", err)
		}
		targetID = id
	}
	return gw.SendAckFromHost(protocol.EventAck{
		EventID:      strings.TrimSpace(eventID),
		TargetPeerID: targetID,
		Status:       strings.TrimSpace(status),
		Message:      strings.TrimSpace(message),
		AppID:        "lanparty.gui",
	})
}
