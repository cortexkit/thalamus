"""Hold the consumer down for longer than the retry budget, and see what is lost.

A module the daemon launched from its config is replaced about eighty seconds after it
stops answering, so an outage induced by suspending one cannot last longer than that
however long it is asked for. Reaching the end of the retry budget therefore needs the
replacement prevented rather than a bigger number, which is what the loop below does.

Somewhere the consumer is not configured -- a provider that merely connected, which the
daemon never relaunches because it has no recorded program to run -- none of this is
necessary, and stopping it once is enough.
"""
import os, subprocess, sys, time
sys.path.insert(0, "/e2e")
import assert_outage_survival as m

SELF = {str(os.getpid()), str(os.getppid())}


def consumer_pids():
    """Live consumer pids, never including this process or its parent.

    A process search by name matches anything whose command line contains the name,
    including a shell running a script that mentions it. Killing that set kills the
    search itself, which reads as the experiment crashing.
    """
    out = subprocess.run(["pgrep", "-f", "ck-mc --subc"], capture_output=True, text=True).stdout
    return [p for p in out.split() if p not in SELF and os.path.exists(f"/proc/{p}")]


before = m.ledger_command_ids()
interceptions = m.interception_count()
m.arm_reduction("3", turn=4)
seen = m.calls_on_the_wire()
driver = subprocess.Popen(
    [sys.executable, "/e2e/drive.py", "--turns", "6", "--corpus", "/corpus"],
    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
)

# The outage has to be in place BEFORE the call is collected, not after.
#
# Delivery follows collection within milliseconds, so waiting to observe collection and
# only then taking the consumer down means waiting until after the delivery has already
# succeeded: the hold then runs its full length against work that is finished, and the
# run reports the budget outlasting an outage it never met.
#
# So the trigger is the call appearing on the provider's log, which happens while the
# response is still streaming. That leaves the question collection would have answered --
# whether the call was collected at all -- to be settled AFTER the hold, from the counter.
called = set()
deadline = time.time() + 300
while time.time() < deadline:
    called = m.calls_on_the_wire() - seen
    if called or driver.poll() is not None:
        break
    time.sleep(0.02)
m.disarm_reduction()
if not called:
    driver.kill()
    print("REFUSED: no reduction call, so there was nothing to lose")
    raise SystemExit(2)
print(f"  reduction called: {sorted(called)}")

held_for = 240
end = time.time() + held_for
while time.time() < end:
    for pid in consumer_pids():
        subprocess.run(["kill", "-9", pid], check=False)
    time.sleep(0.3)
try:
    driver.wait(timeout=120)
except subprocess.TimeoutExpired:
    driver.kill()
print(f"  consumer held down {held_for}s, against a retry budget of about 150s")

# Asked now rather than before the hold, because collection could not be observed without
# also waiting out the delivery it precedes. A call the gateway never collected was never
# delivered either, and its absence from the ledger would otherwise read as a delivery
# that failed.
if not m.interception_count() > interceptions:
    print("REFUSED: the call was never collected, so delivery was never attempted")
    raise SystemExit(2)

time.sleep(20)
arrived = m.ledger_command_ids() - before
if arrived:
    print(f"SURVIVED: {sorted(arrived)} reached the ledger, so the budget outlasted the outage")
    raise SystemExit(1)
print("LOST, as expected: nothing reached the ledger once the budget expired")
