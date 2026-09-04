#!/usr/bin/env python3
"""Drive a real Claude Code session through a terminal and report what happened.

The harness only compacts on its own when it believes it is talking to a person: under
`-p` it goes straight from sending to refusing, so a scripted run can never reach the
code that handles a compaction. This gives it a terminal and types into it.

Prompts are sent one at a time and each reply is waited for, because the harness accepts
input while it is still answering and would otherwise interleave turns.
"""
import argparse
import glob
import json
import os
import pty
import re
import select
import sys
import time

ANSI = re.compile(rb"\x1b\[[0-9;?]*[a-zA-Z]|\x1b\][^\x07]*\x07|\x1b[()][AB012]")


class Session:
    def __init__(self, argv, env, log):
        self.log = log
        self.pid, self.fd = pty.fork()
        if self.pid == 0:
            os.environ.update(env)
            os.execvp(argv[0], argv)
        self.buf = b""

    def read_until_idle(self, timeout):
        """Collect output until the harness stops producing any for a full second.

        A quiet period is the signal rather than a prompt pattern: the prompt is drawn
        with box characters that vary between versions, and matching them would make the
        driver silently wait forever on a version that draws them differently.
        """
        deadline = time.time() + timeout
        last = time.time()
        out = b""
        while time.time() < deadline:
            r, _, _ = select.select([self.fd], [], [], 0.3)
            if r:
                try:
                    chunk = os.read(self.fd, 65536)
                except OSError:
                    break
                if not chunk:
                    break
                out += chunk
                last = time.time()
            elif time.time() - last > 1.5 and out:
                break
        return out

    def send(self, text):
        """Type text, then submit it as a separate keystroke.

        The harness treats a burst of input arriving in one read as pasted content, and a
        newline inside pasted content is a line break rather than a submit. Sending the
        two together works for short prompts and silently stops working as they grow: the
        text appears in the input box, the driver moves on, and the turn is never sent.
        """
        os.write(self.fd, text.encode())
        time.sleep(0.3)
        os.write(self.fd, b"\r")

    def close(self):
        try:
            os.write(self.fd, b"\x03")
            time.sleep(0.2)
            os.close(self.fd)
        except OSError:
            pass


def clean(raw):
    return ANSI.sub(b"", raw).decode("utf-8", "replace")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--turns", type=int, default=12)
    ap.add_argument(
        "--corpus",
        default="",
        help="directory of files to have the harness read, one per turn, to grow the "
        "conversation by tool results rather than by typed input",
    )
    ap.add_argument("--gateway", default="http://127.0.0.1:8377")
    ap.add_argument("--mcp-config", default="/e2e/mcp.json")
    ap.add_argument("--model", default="sonnet")
    ap.add_argument(
        "--continue-session",
        action="store_true",
        dest="continue_session",
        help="resume the most recent conversation instead of starting a new one, so "
        "several invocations compose into one long session",
    )
    ap.add_argument("--transcript", default="/state/work/drive-transcript.txt")
    args = ap.parse_args()

    env = dict(os.environ)
    env.update({
        "ANTHROPIC_BASE_URL": args.gateway,
        "ANTHROPIC_API_KEY": "fake",
        "XDG_RUNTIME_DIR": "/run/ck",
        "TERM": "xterm-256color",
    })

    argv = [
        "claude", "--model", args.model,
        "--mcp-config", args.mcp_config, "--strict-mcp-config",
        "--dangerously-skip-permissions",
    ]
    # Continuing the previous conversation rather than starting one, so a run made of
    # several invocations is ONE session. Without it each invocation is a fresh
    # conversation that folds its own history from nothing, and no amount of driving
    # accumulates: the compartment count per session stays at one however many turns
    # are sent, while the totals across the run keep rising and look like progress.
    if args.continue_session:
        argv.append("--continue")

    s = Session(argv, env, args.transcript)
    transcript = open(args.transcript, "w")

    # The startup questions are answered in the harness's own settings before it starts,
    # so nothing here has to recognise a menu. A driver that answered them by reading the
    # screen would be matching text drawn with cursor positioning rather than spaces, and
    # would send digits into the prompt box whenever the match failed.
    #
    # Refused rather than worked around if one appears anyway: a menu on screen means the
    # settings did not take, and every turn after it would be typed somewhere unintended
    # while the run reported them as sent.
    screen = clean(s.read_until_idle(60))
    transcript.write(screen)

    # A harness that refused to start leaves a terminal that still accepts typing and
    # still echoes it back, so every later turn reads its own prompt as the reply and the
    # run reports every turn sent. Nothing downstream can tell the difference: no request
    # reaches anything, which is indistinguishable from a conversation that stayed small.
    for failure in ("Invalid MCP configuration", "config file not found", "command not found"):
        if failure.lower() in screen.lower():
            print(f"REFUSED: the harness did not start ({failure})", file=sys.stderr)
            print(screen[-400:], file=sys.stderr)
            s.close()
            return 2
    # Spaces are dropped because the harness draws these screens with cursor positioning
    # rather than with the text laid out as written.
    flat = screen.replace(" ", "")
    for marker in (
        "trustthisfolder",
        "BypassPermissions",
        "Choosethetextstyle",
        "Selectloginmethod",
        "customAPIkeyinyourenvironment",
    ):
        if marker in flat:
            print(
                f"startup prompt on screen ({marker}): the harness settings did not take",
                file=sys.stderr,
            )
            s.close()
            return 2

    # Conversations grow by what TOOLS return, not by what is typed. A turn of typed text
    # large enough to matter cannot be delivered anyway: a terminal accepts input a
    # keystroke at a time, so the harness is still receiving one prompt while the driver
    # believes it has sent the next.
    #
    # So each turn asks for a file to be read. The reply is small, the tool result is
    # large, and the conversation grows the way a working session's does.
    # Files only, found at any depth. A corpus directory holding directories yields turns
    # that ask for a directory to be read, which the harness answers in a sentence: the
    # drive runs, every turn succeeds, and the conversation never grows -- so nothing
    # downstream that needs a large conversation can happen, for a reason that looks
    # nothing like the shape of the corpus.
    corpus = (
        sorted(
            path
            for path in glob.glob(os.path.join(args.corpus, "**", "*"), recursive=True)
            if os.path.isfile(path)
        )
        if args.corpus
        else []
    )
    if args.corpus and not corpus:
        print(f"REFUSED: no files under {args.corpus}, so no turn can grow the conversation")
        s.close()
        return 2

    sent = 0
    for i in range(args.turns):
        if corpus:
            target = corpus[i % len(corpus)]
            prompt = f"Read {target} in full and reply with only the word ok."
        else:
            prompt = f"Turn {i + 1}: reply with the single word ok."
        s.send(prompt)
        out = clean(s.read_until_idle(120))
        transcript.write(f"\n--- turn {i + 1} ---\n{out}")
        transcript.flush()
        sent += 1
        print(f"  turn {i + 1}: {len(out)} bytes")
        # A reply that merely contains the prompt is the terminal's own echo. It is the
        # signature of typing into something that is no longer running, and it counts as a
        # turn under any check that only looks at whether output appeared.
        if prompt.strip() and prompt.strip() in out and len(out) < len(prompt) + 40:
            print(
                f"REFUSED: turn {i + 1} read back only its own prompt, so nothing is "
                "answering",
                file=sys.stderr,
            )
            s.close()
            return 2
        # A turn that produced no visible reply cannot be confirmed to have reached the
        # model, which is not the same as knowing it did not: an empty scrape is also what
        # a rendering failure or a mistimed read looks like. Either way it is unconfirmed,
        # and counting unconfirmed turns as sent is how every earlier version of this
        # driver reported a full run while the gateway recorded nothing.
        #
        # Length stands in for "a reply happened" because a terminal scrape offers nothing
        # better: there is no structured signal here, only characters. The assumption is
        # that a real reply exceeds 40 characters, which a one-word answer does not, so a
        # drive whose prompts invite terse replies is refused rather than measured. That
        # direction is deliberate: a run wrongly refused is noticed immediately, while a
        # run wrongly passed removes the doubt that would have found the fault. Raising
        # this number to turn a red run green would trade the second for the first.
        #
        # What else moves this count, none of which is the subject being measured: the
        # echoed prompt, terminal wrapping, and any escape sequences the harness emits.
        # Change the prompt format or the terminal width and the number moves while the
        # thing it stands for has not, so the threshold needs re-deriving rather than
        # nudging whenever any of those change.
        if len(out) < 40:
            print(f"  turn {i + 1} produced no visible reply, so it cannot be counted "
                  f"as sent", file=sys.stderr)
            s.close()
            return 2
        if "Context limit reached" in out:
            print("  harness refused to send; stopping")
            break

    s.close()
    transcript.close()
    print(f"turns sent: {sent}")
    print(f"transcript: {args.transcript}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
