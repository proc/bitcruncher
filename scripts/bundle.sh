#!/bin/bash
# Build bitcruncher and package it as dist/bitcruncher.app
#
# UNIVERSAL=1 builds for both Apple silicon and Intel (needs both rustup targets) and also
# writes dist/bitcruncher-<version>-macos-universal.zip; this is what the release workflow runs.
set -euo pipefail
cd "$(dirname "$0")/.."

VERSION=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
APP=dist/bitcruncher.app

# Matches LSMinimumSystemVersion below.
export MACOSX_DEPLOYMENT_TARGET=12.0

rm -rf "$APP"
mkdir -p "$APP/Contents/MacOS" "$APP/Contents/Resources"
if [ "${UNIVERSAL:-}" = 1 ]; then
  cargo build --release --locked --target aarch64-apple-darwin --target x86_64-apple-darwin
  lipo -create -output "$APP/Contents/MacOS/bitcruncher" \
    target/aarch64-apple-darwin/release/bitcruncher target/x86_64-apple-darwin/release/bitcruncher
else
  cargo build --release
  cp target/release/bitcruncher "$APP/Contents/MacOS/bitcruncher"
fi

# Icon: assets/icon.png (1024x1024, rendered from assets/icon.svg) -> .icns
ICONSET=$(mktemp -d)/bitcruncher.iconset
mkdir -p "$ICONSET"
for s in 16 32 128 256 512; do
  sips -z $s $s assets/icon.png --out "$ICONSET/icon_${s}x${s}.png" >/dev/null
  sips -z $((s * 2)) $((s * 2)) assets/icon.png --out "$ICONSET/icon_${s}x${s}@2x.png" >/dev/null
done
iconutil -c icns "$ICONSET" -o "$APP/Contents/Resources/bitcruncher.icns"

cat > "$APP/Contents/Info.plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleName</key><string>bitcruncher</string>
  <key>CFBundleDisplayName</key><string>bitcruncher</string>
  <key>CFBundleIdentifier</key><string>app.bitcruncher</string>
  <key>CFBundleExecutable</key><string>bitcruncher</string>
  <key>CFBundleIconFile</key><string>bitcruncher</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>CFBundleInfoDictionaryVersion</key><string>6.0</string>
  <key>CFBundleShortVersionString</key><string>${VERSION}</string>
  <key>CFBundleVersion</key><string>${VERSION}</string>
  <key>LSMinimumSystemVersion</key><string>12.0</string>
  <key>LSApplicationCategoryType</key><string>public.app-category.utilities</string>
  <key>NSHighResolutionCapable</key><true/>
  <key>NSSupportsAutomaticGraphicsSwitching</key><true/>
  <key>NSHumanReadableCopyright</key><string>bitcruncher ${VERSION}</string>
  <key>NSLocalNetworkUsageDescription</key><string>bitcruncher discovers BitTorrent peers on your local network and sets up port forwarding on your router.</string>
  <key>NSAppTransportSecurity</key>
  <dict><key>NSAllowsLocalNetworking</key><true/></dict>
  <key>CFBundleDocumentTypes</key>
  <array>
    <dict>
      <key>CFBundleTypeName</key><string>BitTorrent Document</string>
      <key>CFBundleTypeRole</key><string>Viewer</string>
      <key>LSHandlerRank</key><string>Default</string>
      <key>CFBundleTypeExtensions</key><array><string>torrent</string></array>
      <key>CFBundleTypeMIMETypes</key><array><string>application/x-bittorrent</string></array>
      <key>LSItemContentTypes</key><array><string>org.bittorrent.torrent</string></array>
    </dict>
  </array>
  <key>UTImportedTypeDeclarations</key>
  <array>
    <dict>
      <key>UTTypeIdentifier</key><string>org.bittorrent.torrent</string>
      <key>UTTypeDescription</key><string>BitTorrent Document</string>
      <key>UTTypeConformsTo</key><array><string>public.data</string></array>
      <key>UTTypeTagSpecification</key>
      <dict>
        <key>public.filename-extension</key><array><string>torrent</string></array>
        <key>public.mime-type</key><array><string>application/x-bittorrent</string></array>
      </dict>
    </dict>
  </array>
  <key>CFBundleURLTypes</key>
  <array>
    <dict>
      <key>CFBundleURLName</key><string>BitTorrent Magnet Link</string>
      <key>CFBundleTypeRole</key><string>Viewer</string>
      <key>CFBundleURLSchemes</key><array><string>magnet</string></array>
    </dict>
  </array>
</dict>
</plist>
EOF
plutil -lint "$APP/Contents/Info.plist" >/dev/null

# Ad-hoc signature so Gatekeeper/TCC treat the bundle consistently on this Mac.
codesign --force --sign - "$APP" >/dev/null 2>&1 || echo "warning: codesign failed (app is unsigned)"

echo "Built $APP ($(du -sh "$APP" | cut -f1))"

if [ "${UNIVERSAL:-}" = 1 ]; then
  ZIP=dist/bitcruncher-${VERSION}-macos-universal.zip
  rm -f "$ZIP"
  ditto -c -k --keepParent "$APP" "$ZIP" # ditto keeps the signature and symlinks intact
  echo "Built $ZIP"
fi
