#!/usr/bin/env bash
set -euo pipefail

# Download on a networked builder, then stage the verified archive on Windows:
#   fetch.sh download <bundle-directory> [version]
#   fetch.sh stage <bundle-directory> <destination-directory> [version]
# Neither mode runs Claude Code or any npm package scripts. Set
# THALAMUS_CLAUDE_CODE_BIN to <destination-directory>/claude.exe for the tests.
mode=${1:-}
case "$mode:$#" in
    download:2|download:3) version=${3:-2.1.358} ;;
    stage:3|stage:4) version=${4:-2.1.358} ;;
    *) echo "Usage: $0 download <bundle> [version] | stage <bundle> <destination> [version]" >&2; exit 2 ;;
esac
case "$version" in
    2.1.358)
        integrity='sha512-b9yS5gEnQTGbNsu3FIhbqlgQ9g7Yplc9VCZWuOHR2Y4Wc996iZ/u8+3BE8W2IkPGn0+iqnaX/7gQ+NZbL3OHGA=='
        ;;
    2.1.357)
        integrity='sha512-/Jf+46Z2miDNGQZzYuGNApikSv7ZmhOxAzMw2z102vpl7Sy7EyIG0AbV2ClhqY6zKRvdR5IbABqTHfih5ifYAg=='
        ;;
    2.1.356)
        integrity='sha512-8zNgZhyt54ncy7yQpqnK7f5ZNBACpmLijnEohBpgChobrZbwhKlZDGkpU5P7Ymp35HmX23hrC1hP8rYJbaz+TA=='
        ;;
    2.1.355)
        integrity='sha512-at4E9QCpyNIKHVGQaMSfF/vRqMBvYmGGJvbS3QCBhNERi7WD8ACch9WwEgA2im2AQBnBM/UJ+8gC/aQT1yETkA=='
        ;;
    2.1.354)
        integrity='sha512-X+y1l/wcy1xKjwT8hQmXp2zsD4BbX2wOSrJkopQ8Iodc7mvrf+RNM7Iqhtw5qT8PjMfYfnnmjtfTgyoP35owbw=='
        ;;
    2.1.353)
        integrity='sha512-vEibuwX/lH9VOGT/A4mOSTAlNSKeduY9o0vIQSnFCKbc38Gcrs6hbIuuUKfdAllH8Me6nfO2/s/+dxrBfCM8Sg=='
        ;;
    2.1.352)
        integrity='sha512-24We+st8vJQCn+EaOp6Op7gbS50yFU+ulHUaBdTDup0T2aTEdyz9UzGLyIalFUhG+x0Pmk1F72jW1x20vaoZYA=='
        ;;
    2.1.351)
        integrity='sha512-mmG7/OsMRturMyFpJQZ1EcTpXwWSLLoEnFI69XGgtcyR9S9Hl7xsAQwyh7BE1nuYv19BOA2J08o6mIpNm/7QfA=='
        ;;
    2.1.350)
        integrity='sha512-zQo8qj8zKT82MBOLI5CL7dUjHuOrBh9B3A6wBy5kN9BA2jRXBzvNE/YbYAZABhkKf3xfO7XtyY4r5stt8Rb9oQ=='
        ;;
    2.1.349)
        integrity='sha512-XIuWXZ1JFbUtHZuvqg2awV6SFpn3CnXDoEw2osfmZVQwmStXaBEKQCyHIrb4YX3Q1SXnpCXO/dd0T/dWZTkvjg=='
        ;;
    2.1.348)
        integrity='sha512-noGrZBB6olZ9wU5EFlxPm0qTivBCdvYiVfl3xVW6zHsdcSjz83R8w5JB/5kfcyaRCjke+/hg5VBCWO0/UyLkmg=='
        ;;
    2.1.347)
        integrity='sha512-vzXroKHb0puGbXM+di816WKxdRh307fgvvjmxJKVCR31XqQkgHBW4wSZHAdmRS7nMta+VpZT68+aNmbwk72a8g=='
        ;;
    2.1.346)
        integrity='sha512-lsfQLcDdCNeVx1go8Xz7u8ubi+d99wdUvFEKoj2DIY2AspCXSvQe4T1TR1wp1mhw3Fg2VJ7sbGpCPuN0+WmQVQ=='
        ;;
    2.1.341)
        integrity='sha512-qWl2anupdHJEU7930NOtF96LQjFTfJaAfUdlMnTi0Q2d8WVfGMz7rnxQuhccfBsosFvMRh84Bcg0IH1o7++EhQ=='
        ;;
    2.1.337)
        integrity='sha512-UL6I9L06tdtIB0hULFTJjqzE0JMtvi03sNb0KVKTiqO/UrRKVsDlUEjSDZQ1Y5k9459i74V2GpXo9VtMZEAoaw=='
        ;;
    2.1.336)
        integrity='sha512-IdscRRyeyDsUnyrBI2XfF/mUa89TYB3DjIBbZRGLJLvXv0yrEUucvt3OMzJDsNr0yC6m1J60dZYqwiSz58LOdg=='
        ;;
    2.1.335)
        integrity='sha512-nQ5A0XxYUw3CT4PevwWa1nr4fM43vs18kmfmLXEWJ4GANF5+U0g5+sSw2+a6hqGQb1/CFacukHVuuWEmdwjFKw=='
        ;;
    2.1.332)
        integrity='sha512-BqPm3Fqw8LqRooC8QZUVAfaepl+jNb7JV1yp1atCyoU6kpm1CZ7z/6+IUHsrD8ljq/K2yb13obMw0mo3BA5dzw=='
        ;;
    *) echo "No verified Claude Code Windows x64 download for $version" >&2; exit 2 ;;
esac
archive=claude-code-win32-x64-$version.tgz
bundle=$2

verify() {
    node - "$1" "$integrity" <<'JS'
const { createHash } = require('node:crypto');
const { createReadStream } = require('node:fs');
const [path, expected] = process.argv.slice(2);
(async () => {
    const hash = createHash('sha512');
    for await (const chunk of createReadStream(path)) hash.update(chunk);
    const actual = 'sha512-' + hash.digest('base64');
    if (actual !== expected) throw new Error(`SHA-512 mismatch for ${path}: ${actual}`);
    console.log(`${actual}  ${path}`);
})().catch(error => { console.error(error.message); process.exitCode = 1; });
JS
}

case "$mode" in
    download)
        mkdir -p "$bundle"
        stage=$(mktemp -d "$bundle/.fetch.XXXXXX")
        trap 'rm -rf "$stage"' EXIT
        curl --fail --location --retry 3 --silent --show-error \
            --output "$stage/$archive" "https://registry.npmjs.org/@anthropic-ai/claude-code-win32-x64/-/$archive"
        verify "$stage/$archive"
        mv -f "$stage/$archive" "$bundle/$archive"
        ;;
    stage)
        verify "$bundle/$archive"
        destination=$3
        mkdir -p "$destination"
        stage=$(mktemp -d "$destination/.extract.XXXXXX")
        trap 'rm -rf "$stage"' EXIT
        tar -xzf "$bundle/$archive" -C "$stage" package/claude.exe
        mv -f "$stage/package/claude.exe" "$destination/claude.exe"
        echo "Staged Windows x64 Claude Code $version: $destination/claude.exe"
        ;;
esac
