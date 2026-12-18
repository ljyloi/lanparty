#!/usr/bin/env bash
set -euo pipefail

# Packages a compiled macOS lanparty-gui binary into a LANParty.app bundle.
# Usage: deploy/package-macos-app.sh <binary-path> <output-app-dir> [version]

if [ "$#" -lt 2 ]; then
  echo "usage: $0 <binary-path> <output-app-dir> [version]" >&2
  exit 1
fi

BIN_PATH="$1"
APP_DIR="$2"
RAW_VERSION="${3:-0.1.0}"
BUNDLE_VERSION="${RAW_VERSION#v}"
if [ -z "${BUNDLE_VERSION}" ] || [ "${BUNDLE_VERSION}" = "dev" ]; then
  BUNDLE_VERSION="0.0.0"
fi

rm -rf "${APP_DIR}"
mkdir -p "${APP_DIR}/Contents/MacOS" "${APP_DIR}/Contents/Resources"
cp "${BIN_PATH}" "${APP_DIR}/Contents/MacOS/lanparty-gui"
chmod +x "${APP_DIR}/Contents/MacOS/lanparty-gui"

cat > "${APP_DIR}/Contents/Info.plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleDevelopmentRegion</key>
  <string>zh_CN</string>
  <key>CFBundleExecutable</key>
  <string>lanparty-gui</string>
  <key>CFBundleIdentifier</key>
  <string>io.github.ljyloi.lanparty</string>
  <key>CFBundleInfoDictionaryVersion</key>
  <string>6.0</string>
  <key>CFBundleName</key>
  <string>LANParty</string>
  <key>CFBundleDisplayName</key>
  <string>LANParty</string>
  <key>CFBundlePackageType</key>
  <string>APPL</string>
  <key>CFBundleShortVersionString</key>
  <string>${BUNDLE_VERSION}</string>
  <key>CFBundleVersion</key>
  <string>${BUNDLE_VERSION}</string>
  <key>LSMinimumSystemVersion</key>
  <string>12.0</string>
  <key>NSHighResolutionCapable</key>
  <true/>
  <key>NSLocalNetworkUsageDescription</key>
  <string>LANParty 需要访问本地局域网，以发现同网段联机玩家并建立 P2P 虚拟局域网直连。</string>
  <key>NSMicrophoneUsageDescription</key>
  <string>LANParty 需要访问麦克风，用于在开黑语音频道中与队友进行端到端加密语音通话与本地试麦。</string>
  <key>NSScreenCaptureUsageDescription</key>
  <string>LANParty 需要录屏与系统音频权限，用于通过 P2P 虚拟局域网向房间内队友实时共享游戏画面与游戏声音。</string>
  <key>CFBundleURLTypes</key>
  <array>
    <dict>
      <key>CFBundleTypeRole</key>
      <string>Viewer</string>
      <key>CFBundleURLName</key>
      <string>io.github.ljyloi.lanparty</string>
      <key>CFBundleURLSchemes</key>
      <array>
        <string>lanparty</string>
      </array>
    </dict>
  </array>
</dict>
</plist>
EOF

if command -v codesign >/dev/null 2>&1; then
  codesign --force --deep --sign - "${APP_DIR}"
fi
