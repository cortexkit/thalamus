"""A real PTY and a terminal emulator; no RPC or host patches."""
import codecs
import fcntl
import os
import pty
import select
import signal
import struct
import subprocess
import termios
import time

import pyte


class Terminal:
    def __init__(self, argv, env, cwd, output, rows=42, columns=120, background=None):
        self.master, slave = pty.openpty()
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack('HHHH', rows, columns, 0, 0))
        self.process = subprocess.Popen(argv, stdin=slave, stdout=slave, stderr=slave, cwd=cwd, env=env)
        os.close(slave)
        self.screen = pyte.Screen(columns, rows)
        self.stream = pyte.Stream(self.screen)
        self.decoder = codecs.getincrementaldecoder('utf-8')('replace')
        self.raw = output.open('wb')
        self.background = background

    def pump(self, seconds: float = 1):
        until = time.monotonic() + seconds
        while time.monotonic() < until:
            if not select.select([self.master], [], [], min(.1, max(0, until-time.monotonic())))[0]:
                continue
            try:
                data = os.read(self.master, 65536)
            except OSError:
                break
            if not data:
                break
            self.raw.write(data)
            self.raw.flush()
            # Answer terminal discovery, not application dialogs.
            if b'\x1b[6n' in data:
                os.write(self.master, b'\x1b[1;1R')
            if b'\x1b[c' in data or b'\x1b[0c' in data:
                os.write(self.master, b'\x1b[?1;2c')
            if self.background and b'\x1b]11;?' in data:
                os.write(self.master, b'\x1b]11;rgb:' + self.background + b'\x1b\\')
            self.stream.feed(self.decoder.decode(data))

    def send(self, text, delay=.6):
        os.write(self.master, text.encode())
        self.pump(delay)

    def capture(self):
        return '\n'.join(line.rstrip() for line in self.screen.display).rstrip()

    def close(self):
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
            try:
                self.process.wait(5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(5)
        self.raw.close()
        os.close(self.master)
