#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
if [[ $# -gt 2 ]]; then
    echo "Usage: $0 [destination-directory] [2.3.2|2.4.1|2.4.2|2.4.3|2.4.4|2.4.5|2.4.6|2.5.0|2.5.1|2.6.0|2.6.1|2.6.2|2.6.3|2.6.4|2.6.5|2.6.6|2.6.7|2.7.0]" >&2
    exit 2
fi
# Accept only the checksummed glibc x64 Linux releases.
version=${2:-2.5.1}
case "$version" in
    2.3.2)
        archive_sha256=845468e35aa5a2b574945a0b96675e64c604f5279ced9aa7245068d8c0b6f6bb
        binary_sha256=e6543f6e5c39c40971ba38afd1819ac852c29ac735b5a89065d3d148d47f27ad
        ;;
    2.4.1)
        archive_integrity=sha512-FYQAnneVlLmqy862674vvRVkj8yHuZAFHJGV3UCGQxo8aKG58IHPKrspbxruVajnIEpb0t8PeO63H/oW4vJG5A==
        archive_sha256=9dbef68f231a311b56441c73c7bec01f6d87ebe44523ad14a7ba4716ff5c2031
        binary_sha256=ec93043f18f8a6b4d8e71ec9260e292ba6f91b66b142782135d40f0b58b0c152
        ;;
    2.4.2)
        archive_integrity=sha512-ixF2h06p99LEAreP0DRTqX2IgBLkKNbnRNNrBk0a40k48SVx3l0YxcJOHdoujiXWm97K4LjWXQ7fCS0nHw2lXA==
        archive_sha256=99d288cb5c68411622cbd5a5629afb8f07110cd0a748d7cdd7eb34b08cf56f5a
        binary_sha256=523b1502d1d556998b0904235cef65eb1d8cf8362b4e2faa7ae7a170c9a44cd4
        ;;
    2.4.3)
        archive_integrity=sha512-omqmwxOaacxdw7hsHRZ2d7MX6ivX0iUUBX3WxUIrCXwcliFW9xcnkj86Mn+Cd4PMnc1ACqMKDcOJKjVEIO8NaA==
        archive_sha256=e1fbde9c041bab547842149d09273f387aa4062fda51f9c16af7dc339abb01be
        binary_sha256=a96b460eb050b92ae49ab6598d6652790870c8e211c325ad907f89ebd54ea184
        ;;
    2.4.4)
        archive_integrity=sha512-INPN459nna3+9qIsYpbUHL/lNRNFJG8xO6F80FGoVThDp/zsuLTdMpFRvzTvAp0qjA0q4Ob5b/ZJFopyEViYRQ==
        archive_sha256=199f7fedf5d86784d2143a1d2315a38dd1f1f98431acac2caf96e01391fed251
        binary_sha256=fcd03c183ab007679b84b4d0ade27cc8d71c009db5a1f5f306c87b2380c0bb40
        ;;
    2.4.5)
        archive_integrity=sha512-Y5N2G9CK3OyyNA32y4kI/zuQytLAeOJAWBJB/GGJVtSz7cZ1w2HM+mRd1GKuU51+8tQUrhLEmq96uaCfJF0mMQ==
        archive_sha256=b8267b620dc96ff1b093c25a601226e315c346b9eb9a5ab0a8be5849ac871c7e
        binary_sha256=2447043d446e3de367d76f2b9b46983d317c53ec058e020178b13ec096c02181
        ;;
    2.4.6)
        archive_integrity=sha512-yTgIhVV52NAgbbRQZ+p/Y7nhGIXLuqJQXjE6LpVXjll77YsjFdpOrx1wXWHfswXoZHnwpY4MEKf5Kz40eBBU6g==
        archive_sha256=7ea1bb324f2b9953aef0c477fd34c32059f73c2e92eecac089f9243691574c95
        binary_sha256=0ca5e1a52f4854d8c75b60bd10de1bcde087defbde90f1344e6d65dd0c242971
        ;;
    2.5.0)
        archive_integrity=sha512-YpDnfdoTHGqY0GIzcN5UC9FLSAuLq4TGW6thd53Eb3Q/XW2nwB3U7qxlitjxFHDdBi1qjpFGmDJhc7YOIsZpYw==
        archive_sha256=a74ab35125fb366ca9aa367c8ad0880d04a430ef2f33b2b141ad15ececb1d522
        binary_sha256=ad7ec72fd40aa52e8d0e08061b1084f2eb3416a4eeb505078ec402c6f47e6bb5
        ;;
    2.5.1)
        archive_integrity=sha512-U0NG5ofVscMnoZoDas9NUfZ+6dDc26Tm1yhBBpcR2LioteLzy4dyKjxYVFTFjS0UinqiKLn0iJfbDzG4XUONjg==
        archive_sha256=1619d2272a1431b2fe3404a630d916b358979af24de908b1edf01048f849e308
        binary_sha256=68a16c6e3c1ee6d1872bfdc8d5f42aeedfed863cfff3fc4a69e895678d9e025b
        ;;
    2.6.0)
        archive_integrity=sha512-J5nVlcxo8kR3qcL4t+IsIXgU6v1MM3bPahQpxb3givsaXzQJsNpIp+ugYxfii8FHtDM+SheFCd0ZzMVw3A1+Qg==
        archive_sha256=132dfaf6666a82e575740dce06052ec86c0f0fa96d35ce8a960724daa4b1f0b8
        binary_sha256=ec9508cf530fc83a9b438eac6e2ce150f8684b557a52c94fa5ee535b4baf26b7
        ;;
    2.6.1)
        archive_integrity=sha512-ipy8DEN77YndJ4so3LcuZK9KIUYA/k4SUEF7eGW0Yt8hhiPlR0TZMz7E4UOnl49uYf+3VEoMwf+zZ7a9sz/aOQ==
        archive_sha256=d757e7082fcd6f5490f9af54ec253cfb733b1e176e9fc565abb5baec1575bbae
        binary_sha256=25c545e46011ddbed9db0bd66c6fd5da406548572e51c74e4b918ed1f02761e6
        ;;
    2.6.2)
        archive_integrity=sha512-N+rM0+THR4bNfDzk6IZpTo519uOybNoaZ4GbTp9nMp+pLFzltNQ9tia1rNtO9+gg2n0ChNiZkNGYNvh16ocJ5Q==
        archive_sha256=d0f9c0b30e543c4428aacb2a16b04b0e4d71eed2d7002fd8c1c8fffe6f4fc7a1
        binary_sha256=ebf3cfbb7119517b281efd19011450c37058fc0c2c7505235d046562d2371959
        ;;
    2.6.3)
        archive_integrity=sha512-pho2iWSpTXJkGqN8Ink1x5U3s2nQ7e1sMNoLEvB7N/KgmFYuoBPkRsu/oj6w5QvzwlRjuBmAymRef/fxQzJWhA==
        archive_sha256=60ddede214da4e20e4821a5687fcc0456e944a2723eb4e15ab985fb69265da96
        binary_sha256=ad17f7241abb4b8d564e5fd8e494568262d9dc4690054047b572019dae4f302d
        ;;
    2.6.4)
        archive_integrity=sha512-HN/a2dY8YmULNDTHm13A322DFUSpI8/XmQs2oZeRTiTsiIuJf8fRfhf+tJBq555Ez9YuqMoMBjHUBMIcwUCk+Q==
        archive_sha256=f67bb15c7558cb7a5c4e522f27e952db394107036f44b6123ad41ccc606acb7b
        binary_sha256=8d9d02c4bc679046fe5bf91b9f6a073b35f6a0993da8d37f72b330208cb5be77
        ;;
    2.6.5)
        archive_integrity=sha512-5BsJkHsxKG8kNRvc6vtNLAb1q5EYtJQbRKC7XaSTpuVmmKg8+8xTyBk/kDXnOoFEd1ihyn34S02mRgWzmgn9xg==
        archive_sha256=749efc401d353aa45a64b860ff287cbe3ab0185fd2cc19c6ad5100f8dd0a6618
        binary_sha256=e28957f7e74e5e4776cfad70361363d436e0b5bbe744f4dc73d8e046604b6662
        ;;
    2.6.6)
        archive_integrity=sha512-Hf7kfkEGVWB4DVRNYoVuGv6kGZXOeRmyeQQEoRJC1Y8ucGrxjlrdIg5TH8ovSnjq1v/y3PBG3lQolvMNbyVjwA==
        archive_sha256=9523a559ceaedf0479e3c41e4ab9c1e35d4ad979b63d9389266e9a1b064638a5
        binary_sha256=5328c4344c275168580a3c44657079ecfa4edd5d63602cf98acd3aec76463134
        ;;
    2.6.7)
        archive_integrity=sha512-4pfpm0qmYurFPWJe30ev/hw6BTub0mgdLkBgqukTsQxwOh/DIF0erJsB0mSbT6VSMJS8i/ZyHlMOQVAvSfbvRA==
        archive_sha256=fdde270813c51927d3b1344f91465c253b92141c476639b72048be7a4448a1ab
        binary_sha256=e92f7128630d206bd32ae5a8e9adfed106b1c97082ffdc591e742ae6a396d34f
        ;;
    2.7.0)
        archive_integrity=sha512-BHQKQLSCXRDZwDoc1A1UpOoV/G1bvv8K0RZC9pOqJHyQ6P+O2qnbSdr7UyVRCDfpTS8MO8+KgfdbZYcgvjscZA==
        archive_sha256=f639c89ca8bf2f48f38f24aef00120238594540cacf89f32272e16dcc2e996e1
        binary_sha256=bf3ddd8cf109662af4653847461b6e557dc3cf5b1595af72bfea8dbc837f9f6a
        ;;
    *) echo "Unsupported OpenCode version: $version" >&2; exit 2 ;;
esac
url="https://registry.npmjs.org/@opencode/cli-linux-x64/-/cli-linux-x64-$version.tgz"
destination=${1:-$root/target/opencode-linux-$version}
mkdir -p "$destination"
destination="$(cd "$destination" && pwd)"
stage="$(mktemp -d "$destination/.fetch.XXXXXX")"
trap 'rm -rf "$stage"' EXIT

verify() {
    python3 - "$1" "$2" "${3:-}" <<'PY'
import base64, hashlib, pathlib, sys
path = pathlib.Path(sys.argv[1])
data = path.read_bytes()
actual = hashlib.sha256(data).hexdigest()
if actual != sys.argv[2]:
    sys.exit(f"SHA-256 mismatch: {path}: expected {sys.argv[2]}, got {actual}")
print(f"SHA-256 {actual}  {path}")
if sys.argv[3]:
    actual = 'sha512-' + base64.b64encode(hashlib.sha512(data).digest()).decode('ascii')
    if actual != sys.argv[3]:
        sys.exit(f"Registry integrity mismatch: {path}: expected {sys.argv[3]}, got {actual}")
    print(f"{actual}  {path}")
PY
}

echo "Downloading $url"
curl --fail --location --retry 3 --output "$stage/package.tgz" "$url"
verify "$stage/package.tgz" "$archive_sha256" "${archive_integrity:-}"
tar -xzf "$stage/package.tgz" -C "$stage" package/bin/opencode
verify "$stage/package/bin/opencode" "$binary_sha256"
chmod 755 "$stage/package/bin/opencode"
mv -f "$stage/package/bin/opencode" "$destination/opencode"
# Never execute the Linux binary while staging it on a Mac.
echo "Staged Linux x64 OpenCode $version: $destination/opencode"
