#!/usr/bin/env bash
set -euo pipefail

# Stage the pinned Claude Code glibc x64 Linux binary or an explicitly selected
# release for real-host tests on a Linux build machine.
#
#   probes/claude-code-linux/fetch.sh [destination-directory] [version]
#
# The npm package `@anthropic-ai/claude-code` is only a launcher; the program itself is
# the platform package's single native binary. Both the downloaded archive and the binary
# are checked against the checksums below before anything is moved into place, so a
# changed upload can never be staged under this version's name. The tests then name the
# staged binary in THALAMUS_CLAUDE_CODE_BIN.
root="$(cd "$(dirname "$0")/../.." && pwd)"
if [[ $# -gt 2 ]]; then
    echo "Usage: $0 [destination-directory] [2.1.358 (default), 2.1.357, 2.1.356, 2.1.355, 2.1.354, 2.1.353, 2.1.352, 2.1.351, 2.1.350, 2.1.349, 2.1.348, 2.1.347, 2.1.346, 2.1.341, 2.1.337, 2.1.336, 2.1.335, 2.1.334, 2.1.333, 2.1.332, or 2.1.331]" >&2
    exit 2
fi
version=${2:-2.1.358}
case "$version" in
    2.1.358)
        archive_sha256=2da49c7c61ec87f27789f9f2e0cbd40b39a1dffa156f10df74c3e674cd83368a
        binary_sha256=b4867406bbf4053e627d466a46dde08b509962e4f0cd240deefc08ed440617d5
        ;;
    2.1.357)
        archive_sha256=d6171f94a00222373b9d7ee93b5c052f1d89776c0b549e55e286626a1c430c56
        binary_sha256=13a0a73b1ffac5dd027d6ae91715fe2d23f5c64d6a48ddf70b7012f9ece5dc62
        ;;
    2.1.356)
        archive_sha256=b4dfb333d3555e8ca9bc0a3cb44303f124902b8014aaf63f61088f937606c0d2
        binary_sha256=556830751c7013615cc6a1effdffc6fa8b6f7e851ac618426c58cc319fff68bc
        ;;
    2.1.355)
        archive_sha256=b117921a1b74f2c6a3f97325ec3ca185cdc0180ab8d83eeba8441947632f831f
        binary_sha256=74c5538dddbdbacc701f55ada9b49f5b28790929678fcefe7e2e0c0331e48eb2
        ;;
    2.1.354)
        archive_sha256=2dd8426ef50205ebc6eb8a25aba040b7cce497760573a0dc6c78e39b036030e2
        binary_sha256=90de4f327e39b750d9592f5c5254b398f43b5dbc6faa91dc688b7006966ed7e5
        ;;
    2.1.353)
        archive_sha256=5f988c55cc8cd6f5bfaa8158ab31c46cfacb715d1123f068c1eccfb7c79e7e87
        binary_sha256=6c8bbf41f69362e84ab62bfc261cd6d191de8c8c004fe4c4a93774e4c08df399
        ;;
    2.1.352)
        archive_sha256=aa6c5fe617c96991641336efaa28c37f302a8cd4ea30b7b2c1fae20c0932b2b6
        binary_sha256=8bc94a846d365351c589c3e249b3c15de0f4fa7b17e32b903ad137d9cfdfa2fa
        ;;
    2.1.351)
        archive_sha256=cd0db30fadf476d6503c0d0adeadd91bb2134b55c4ced9889f605410dba38fae
        binary_sha256=cfd667c3c11e5d8678bc2230a69553bd3941332fb163b201dca7187584440850
        ;;
    2.1.350)
        archive_sha256=f08f2e3ad89a3110df7208e762826cfadece71a68683a9a946c97804bf98c6b6
        binary_sha256=0972bc6401c676049a5cf13e99fa331b4185b96d953bd3e42ea8e0f2ba98703f
        ;;
    2.1.349)
        archive_sha256=b3e93b4efa83201311b794be0949c75a6d66c20bb2ad816be382a6d77629de9a
        binary_sha256=860a4ba3e232a69cc8d1df0870a9475d0b00ababbed4fad692e49f82a8c470c4
        ;;
    2.1.348)
        archive_sha256=de881d6f658940ba6fcab5b1a6686828b7d5207304a4c5bc3b875f037fb8dadf
        binary_sha256=4b9d91c439fe61367d06c797a894a59838b82b8b381425660361cf04cfcc5257
        ;;
    2.1.347)
        archive_sha256=bda2246c5f3cac5305da0163f5dd22f04e8dcff23d02c27c151a18e218affa4d
        binary_sha256=4e4eea994ca6eb684ac161b897e1871aa286d900b57cd7a0a813c96cdc394fb9
        ;;
    2.1.346)
        archive_sha256=99130257232466f5f88f078959bf61c7e337e3200c3cc1b7552f70802a17bd9a
        binary_sha256=b76dfbed1b73751a5485bb8d44ea15325854909ac82010a77143b6210c220d06
        ;;
    2.1.341)
        archive_sha256=e2fe8660f0e4724317fb08cfd66c90de8c6fd1b1885710ec43e11b308b210365
        binary_sha256=7ed575937424744e244f16560d71438c1f4e77f3d1487b24d153d2750eb4baaa
        ;;
    2.1.337)
        archive_sha256=707ad7e061a871d06bb8bc6ef2d0b8ea9b75402b106bfc31fae0b3e0806740e9
        binary_sha256=e102f5752019657477a0f39f9c8eed2bab7bf99e6adbbe4be10f939a8990e282
        ;;
    2.1.336)
        archive_sha256=d34581cc521bc47fdc4882a580388edee8cc350219c57c77896a2d8e17d42260
        binary_sha256=5d3404165dbce2799e52375361a3704151c927cdb1c7d2b42ec7847aa21f26da
        ;;
    2.1.335)
        archive_sha256=9f43aaed22c75789d205bbe3fc6bea924aeefdbff411d95ae18fd1509d7e922f
        binary_sha256=bddfd8542422b9ffa26d9d21e5cad439fa825a211ec471cbe36b79ba51fbd848
        ;;
    2.1.334)
        archive_sha256=7c9da03e96071b6ae1e235cd284e38ac88560270ad0edc3aeaf53eeb2e124511
        binary_sha256=38f89b5acce0c658cd0145adb53b27bcd26fa046f068d858f2df98c9f0467b05
        ;;
    2.1.333)
        archive_sha256=d00457a3653e5ddb2b0f72a08e0ef5ee552ba52f1cdb67c65495f277b669e318
        binary_sha256=d8b4eb85b7df544a72d690779048ec5eff60c1475f00cdd4f73d0c473634967b
        ;;
    2.1.332)
        archive_sha256=1c89f2f1e0bee93742cff8de9181fc07c702ce0651f1492bb3b97487d3a84af1
        binary_sha256=a2df1f41bb00250992926420d0063f89b127cb81abdd284dbefb80c50ff1d026
        ;;
    2.1.331)
        archive_sha256=29aadf516e6d2779ee18e728d88499e89863c82aa12ab0372e472a22e6da2a26
        binary_sha256=4c00839cf46beb2b38ec310105f2d538f7f9321fe46c636299b74bcab94626b1
        ;;
    *) echo "No verified Claude Code Linux download for $version" >&2; exit 2 ;;
esac
url=https://registry.npmjs.org/@anthropic-ai/claude-code-linux-x64/-/claude-code-linux-x64-$version.tgz
destination=${1:-$root/target/claude-code-linux-$version}
mkdir -p "$destination"
destination="$(cd "$destination" && pwd)"
stage="$(mktemp -d "$destination/.fetch.XXXXXX")"
trap 'rm -rf "$stage"' EXIT

verify() {
    python3 - "$1" "$2" <<'PY'
import hashlib, pathlib, sys
path = pathlib.Path(sys.argv[1])
actual = hashlib.sha256(path.read_bytes()).hexdigest()
if actual != sys.argv[2]:
    sys.exit(f"SHA-256 mismatch: {path}: expected {sys.argv[2]}, got {actual}")
print(f"SHA-256 {actual}  {path}")
PY
}

if [[ -x "$destination/claude" ]] && verify "$destination/claude" "$binary_sha256" >/dev/null 2>&1; then
    echo "Already staged: $destination/claude"
    exit 0
fi
echo "Downloading $url"
curl --fail --location --retry 3 --silent --show-error --output "$stage/package.tgz" "$url"
verify "$stage/package.tgz" "$archive_sha256"
tar -xzf "$stage/package.tgz" -C "$stage" package/claude
verify "$stage/package/claude" "$binary_sha256"
chmod 755 "$stage/package/claude"
mv -f "$stage/package/claude" "$destination/claude"
# Never run the Linux binary while staging it on another system.
echo "Staged Linux x64 Claude Code $version: $destination/claude"
