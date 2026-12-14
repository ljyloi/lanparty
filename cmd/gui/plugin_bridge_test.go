package main

import (
	"testing"
)

func TestPluginAndSDKBridgeLifecycle(t *testing.T) {
	app := NewApp()
	app.initPluginsAndSDK(t.TempDir())
	defer app.closePluginsAndSDK()

	// 1. Built-in Pitch-Shift Audio Wasm plugin is auto-discovered and defaults to disabled.
	audioList := app.ListAudioPlugins()
	if len(audioList) != 1 || audioList[0].Manifest.ID != "lanparty.builtin.pitch-shift" {
		t.Fatalf("unexpected built-in audio plugins: %+v", audioList)
	}
	if audioList[0].State.Enabled {
		t.Fatalf("built-in pitch-shift plugin should default to disabled")
	}
	if bundles := app.ActiveAudioPluginBundles(); len(bundles) != 0 {
		t.Fatalf("expected 0 active bundles initially, got %d", len(bundles))
	}

	// Enable + tweak pitch semitones -> ActiveAudioPluginBundles includes wasm_base64 + new param.
	if err := app.SetAudioPluginEnabled("lanparty.builtin.pitch-shift", true); err != nil {
		t.Fatalf("SetAudioPluginEnabled: %v", err)
	}
	if err := app.SetAudioPluginParam("lanparty.builtin.pitch-shift", 0, -3.5); err != nil {
		t.Fatalf("SetAudioPluginParam: %v", err)
	}
	bundles := app.ActiveAudioPluginBundles()
	if len(bundles) != 1 || bundles[0].WasmBase64 == "" {
		t.Fatalf("expected 1 active audio bundle with wasm_base64, got %+v", bundles)
	}
	if got := bundles[0].State.Params[0]; got != -3.5 {
		t.Fatalf("pitch param = %v, want -3.5", got)
	}

	// 2. WASI Tool manager starts cleanly with empty list.
	if tools := app.ListWASITools(); len(tools) != 0 {
		t.Fatalf("expected 0 WASI tools in clean temp dir, got %d", len(tools))
	}

	// 3. Local SDK Gateway starts enabled with RequireAppConsent=true by default.
	sdkSt := app.SDKGatewayStatus()
	if !sdkSt.Enabled || !sdkSt.RequireConsent || sdkSt.HTTPBase == "" || sdkSt.Token == "" {
		t.Fatalf("unexpected initial SDKGatewayStatus: %+v", sdkSt)
	}
	if err := app.SetSDKRequireConsent(false); err != nil {
		t.Fatalf("SetSDKRequireConsent: %v", err)
	}
	if app.SDKGatewayStatus().RequireConsent {
		t.Fatalf("expected RequireConsent=false after toggle")
	}
	if err := app.SetSDKGatewayEnabled(false); err != nil {
		t.Fatalf("SetSDKGatewayEnabled(false): %v", err)
	}
	if app.SDKGatewayStatus().Enabled {
		t.Fatalf("expected SDKGateway disabled after toggle")
	}
}
