#!/usr/bin/env bash
# Sign before packaging; the workflow checksums only the final ZIP.
set -euo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
source_dir="${1:?usage: $0 <source-dir> <asset-dir> <darwin-target> <revision> <notices>}"
asset_dir="${2:?asset directory is required}"
target="${3:?darwin target is required}"
revision="${4:?revision is required}"
notices="${5:?third-party notices file is required}"
[[ "$target" == darwin-arm64 ]] || { echo "not a supported darwin target: $target" >&2; exit 1; }

: "${APP_STORE_CONNECT_API_KEY_PATH:?App Store Connect API key path is required}"
: "${APP_STORE_CONNECT_API_KEY_ID:?App Store Connect API key ID is required}"
: "${APP_STORE_CONNECT_API_ISSUER_ID:?App Store Connect API issuer ID is required}"
[[ -r "$APP_STORE_CONNECT_API_KEY_PATH" ]] || { echo 'App Store Connect API key is not readable' >&2; exit 1; }

# Apple Development can sign the file but cannot notarize it.
identities=$(security find-identity -v -p codesigning)
identity=$(printf '%s\n' "$identities" | awk -F'"' '$2 ~ /^Developer ID Application:/ { print $2 }')
if [[ -z "$identity" || "$identity" == *$'\n'* ]]; then
    echo 'release requires exactly one valid Developer ID Application signing identity' >&2
    exit 1
fi

binary=ck-thalamus-harness
file="$source_dir/$binary"
codesign --force --options runtime --timestamp --sign "$identity" --identifier "$binary" "$file"
codesign --verify --strict "$file"
details=$(codesign -dv "$file" 2>&1)
entitlements=$(codesign -d --entitlements - --xml "$file" 2>/dev/null)
if ! grep -Fxq "Identifier=$binary" <<< "$details" ||
    ! grep -Eq '^CodeDirectory .*flags=[^ ]*\([^)]*runtime[^)]*\)' <<< "$details" ||
    [[ -n "$entitlements" ]]; then
    echo "$file must use the expected identifier and hardened runtime with no entitlements" >&2
    exit 1
fi

python3 "$script_dir/assets.py" pack "$source_dir" "$asset_dir" "$target" "$revision" "$notices"
archive="$asset_dir/$binary-$target.zip"
result=$(xcrun notarytool submit "$archive" \
    --key "$APP_STORE_CONNECT_API_KEY_PATH" \
    --key-id "$APP_STORE_CONNECT_API_KEY_ID" \
    --issuer "$APP_STORE_CONNECT_API_ISSUER_ID" \
    --output-format json --wait)
printf '%s\n' "$result"
if [[ $(printf '%s\n' "$result" | python3 -c 'import json, sys; print(json.load(sys.stdin)["status"])') != Accepted ]]; then
    echo "notarization was not accepted for $archive" >&2
    exit 1
fi
# ZIPs cannot reliably carry stapled tickets. Gatekeeper can look up an
# accepted ticket online even when stapling the archive fails.
if ! xcrun stapler staple "$archive"; then
    echo "::warning title=staple-pending::$archive is notarized but not stapled"
fi
