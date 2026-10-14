#!/bin/bash
# Run the whole hermetic arc and report what was proven, from a clean container.
#
# Everything this needs is here: a real harness, the whole stack, and a fake provider
# standing in for the model. No credential, no network, and nothing that can reach a real
# machine's data.
#
# Each stage is a claim about behaviour rather than a step in a recipe, and a stage that
# could not run says so instead of passing. The distinction matters more than usual here:
# most of these assertions are about something NOT happening, and an arrangement where the
# subject never existed satisfies them all.
set -uo pipefail

IMAGE="${IMAGE:-ck-e2e:latest}"
NAME="${NAME:-ck-e2e-verify}"
MOUNT="${MOUNT:-/tmp/ck-e2e-verify-mount}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/.." && pwd)"

passed=0; failed=0; incomplete=0

stage() {
  local label="$1"; shift
  echo
  echo "--- $label"
  local out; out="$("$@" 2>&1)"; local code=$?
  echo "$out" | sed 's/^/    /'
  case $code in
    0) echo "  PASS  $label"; passed=$((passed+1)) ;;
    2|3) echo "  INCOMPLETE  $label (nothing was proven either way)"; incomplete=$((incomplete+1)) ;;
    *) echo "  FAIL  $label"; failed=$((failed+1)) ;;
  esac
}

in_container() { docker exec "$NAME" "$@"; }

cleanup() { docker rm -f "$NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT

# The scripts are assembled into one directory before being mounted. A single file cannot
# be mounted into a read-only image directory, and the fake provider lives outside this
# directory in the source tree, so mounting each path separately fails on the file.
rm -rf "$MOUNT"; mkdir -p "$MOUNT"
cp "$HERE"/*.py "$HERE"/*.sh "$HERE"/*.jsonc "$HERE"/*.json "$MOUNT/"
cp "$REPO/probes/fake_anthropic.py" "$MOUNT/"
chmod +x "$MOUNT"/*.sh

# Named individually rather than trusted to the copy above, because a missing one is not
# reported by anything that follows: the harness refuses to start, its terminal goes on
# accepting input, and the driver reads its own typing back as replies.
for required in drive.py fake_anthropic.py run.sh mcp.json mcp.jsonc subc.jsonc \
                stack_ready.py \
                assert_compartments.py assert_long_session.py \
                assert_refusal_is_retried.py assert_local_compaction_reply.py \
                assert_post_descent_survives.py; do
  if [ ! -f "$MOUNT/$required" ]; then
    echo "REFUSED: $required did not reach the mount directory"
    exit 2
  fi
done

if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
  echo "REFUSED: no image $IMAGE. Build it first:"
  echo "  gh auth token > /tmp/tok && chmod 600 /tmp/tok"
  echo "  DOCKER_BUILDKIT=1 docker build --secret id=gh_token,src=/tmp/tok -f e2e/Dockerfile -t $IMAGE ."
  exit 2
fi

cleanup
# The usage the provider reports is set HERE, at container start, because the provider
# reads it once when it starts and a stage that exports it later arms nothing while
# looking armed. Reporting a multiple of what was actually sent, rather than a fixed step
# per turn, is what lets a session fold repeatedly: a fixed step keeps climbing after the
# harness discards its history, so the conversation compacts forever and never rebuilds.
docker run -d --name "$NAME" \
  -v "$MOUNT:/e2e:ro" -v "$REPO/crates:/corpus:ro" \
  -e FAKE_USAGE_INFLATE=4.0 -e FAKE_USAGE_STEP=0 -e FAKE_USAGE_CEILING=165000 \
  "$IMAGE" sleep infinity >/dev/null

# FAKE_CONTROL is set here rather than by a later test, because the provider reads it once
# at startup. A test that exports it afterwards arms nothing and looks armed.
in_container bash -c 'FAKE_CONTROL=/state/fake/control.json nohup /e2e/run.sh > /state/run.log 2>&1 &'

# Readiness verifies live module registration in the running subconscious catalog rather
# than counting log events. A log count is vulnerable to daemon log-destination changes
# (such as subc logging under XDG_DATA_HOME) and to repeated reconnects of a single
# module meeting a raw count threshold.
if ! in_container python3 /e2e/stack_ready.py \
    --connection-file /run/ck/subc-connection.json \
    --config /state/config/cortexkit/subc.jsonc \
    --subc-query-bin /usr/local/bin/subc-query \
    --timeout 120; then
  echo "REFUSED: the stack did not come up"
  exit 2
fi

stage "a conversation grows, and a summary request is refused without reaching the provider" \
  in_container bash -c 'cd /state/work && python3 /e2e/drive.py --turns 14 --corpus /corpus >/dev/null 2>&1; python3 /e2e/assert_compaction.py'

# Reads the compactions the stage above already drove, rather than driving its own. The
# probe observes and delegates, so both stages measure the same events and this one costs
# a file read.
stage "a function hook sees those compactions, with the identity the engine holds" \
  in_container bash -c 'python3 /e2e/assert_hook_fires.py --require-carry'

# Placed before the outage stage because it is the slowest thing here and the only one
# that needs a healthy consumer for its whole duration.
stage "a long session accumulates many compartments without corrupting the older ones" \
  in_container bash -c 'python3 /e2e/assert_long_session.py --rounds 5 --turns 10 --min-compartments 10'

# The outage stage races the system it is testing, and usually wins now.
#
# A delivery completes in milliseconds, so there is a real race between the reduction
# reaching the wire and the consumer being stopped behind it. When the delivery wins there
# is nothing left to interrupt. The odds are shortened by holding the provider's reply
# open, which widens the gap the fault has to land in, but the race is still a race.
#
# What makes it includable is that losing is REFUSED rather than reported. The check
# proves the work was still outstanding when the outage began, so the two endings are a
# measurement and an admission, never a wrong verdict. A stage that sometimes says "I
# could not test this" is worth having; one that sometimes says the wrong thing is not.
# When the gateway cannot shrink a conversation for a turn, it answers that turn with an
# error instead of passing the conversation through unshrunk. That is only cheap for the
# user while the harness responds to the error by trying again: if it retries, a brief
# outage is invisible and the user just waits; if it gives up, every request during the
# outage is a failure they see.
#
# Whether it retries is the harness's behaviour, not ours, so a harness upgrade could
# change it and nothing in this repository would notice. Checked here rather than
# remembered from the last time someone measured it. Placed before the outage stage
# because it is quick.
# The harness stores whatever survives its tag-stripping as its ENTIRE prior
# conversation, so a reply it cannot read leaves it unable to compact at all. A unit test
# reimplements that stripping, but only a real harness can say whether the reply is
# accepted, which is what decides whether this gateway answers the request or pays the
# provider to answer it.
stage "the harness accepts a summary this gateway wrote itself" \
  in_container bash -c 'cd /state/work && FAKE_CONTROL=/state/fake/control.json python3 /e2e/assert_local_compaction_reply.py --turns 20'

# The other stages stop once a compaction is acknowledged, so none of them can see a
# failure that begins afterwards. There is such a failure: a conversation that inherits
# its predecessor's history can be accepted at the descent, run normally for roughly
# thirteen to twenty-one turns, and then refuse every turn from that point on. The moment
# the other stages check is the one moment that fault looks healthy.
#
# So this drives well past the descent and asserts on what happens after. It has been
# shown to discriminate rather than merely pass: run against a consumer build carrying
# that fault it fails with the same error the fault produces in production, and against
# the fixed build it completes 58 post-descent turns cleanly.
stage "a descended conversation keeps composing long after the descent" \
  in_container bash -c 'cd /state/work && FAKE_CONTROL=/state/fake/control.json python3 /e2e/assert_post_descent_survives.py --turns 40 --min-post-descent 25'

stage "a refused turn is retried by the harness rather than surfaced immediately" \
  in_container bash -c 'FAKE_CONTROL=/state/fake/control.json python3 /e2e/assert_refusal_is_retried.py'

stage "a reduction survives the consumer being replaced mid-delivery" \
  in_container bash -c 'FAKE_CONTROL=/state/fake/control.json python3 /e2e/assert_outage_survival.py --outage-secs 60 --expect survives'

# The loss experiment is left out for an unrelated reason: it holds the consumer down for
# four minutes and kills every replacement, which leaves the stack unusable for anything
# after it. It is a last-thing-you-run, not a stage.
#   loss_control.py

echo
echo "======================================================================"
echo "  passed $passed   failed $failed   incomplete $incomplete"
if [ "$failed" -gt 0 ]; then
  echo "  VERDICT: something behaved wrongly"
  exit 1
fi
if [ "$incomplete" -gt 0 ] || [ "$passed" -eq 0 ]; then
  # Reported as its own outcome rather than folded into either. A stage that could not run
  # says nothing about the behaviour it was written for, and counting it as a pass is how a
  # suite comes to report success for having done nothing.
  echo "  VERDICT: incomplete, so this run does not establish the arc"
  exit 3
fi
echo "  VERDICT: the whole arc holds"
