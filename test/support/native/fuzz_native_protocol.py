"""Seeded protocol fuzzing of the native helper.

Each case starts the helper with a real child, sends it a random mix of valid,
malformed, stale and truncated commands, then checks what must hold whatever
the owner sends: every packet the helper emits is well formed, raw data never
exceeds the credit granted, the helper exits on its own within its budgets
without a crash or sanitizer report, and the child it started is gone.

Environment: ARBOR_RPC_HELPER (the helper, ideally a sanitizer build),
ARBOR_RPC_FUZZ_CASES (default 150), ARBOR_RPC_FUZZ_SEED (default 1).
A failure prints the seed and case number that reproduce it.
"""
import errno
import fcntl
import os
import random
import select
import struct
import subprocess
import sys
import time

HELPER = os.environ["ARBOR_RPC_HELPER"]
CASES = int(os.environ.get("ARBOR_RPC_FUZZ_CASES", "150"))
SEED = int(os.environ.get("ARBOR_RPC_FUZZ_SEED", "1"))
CHUNK = 16384
BODY_SIZES = {"S": 21, "W": 17, "O": 12, "F": 8, "R": 22, "E": 9}
CHILDREN = [
    ["/bin/cat"],
    ["/bin/sleep", "30"],
    ["/bin/sh", "-c", "exit 7"],
    ["/bin/sh", "-c", "trap '' TERM; cat"],
    ["/bin/sh", "-c", "cat >/dev/null & cat"],
    ["/bin/sh", "-c", "head -c 100000 /dev/zero; sleep 30"],
    ["/nonexistent/arbor-rpc-fuzz"],
]


class Failure(Exception):
    pass


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def packet(kind, token, body=b"", version=2):
    payload = bytes([version]) + kind + struct.pack(">Q", token) + body
    return struct.pack(">I", len(payload)) + payload


class Case:
    def __init__(self, rng):
        self.rng = rng
        self.group = rng.random() < 0.5
        self.cap = rng.choice([1, 16, 4096, 65536])
        self.eof = rng.choice([0, 0, 20])
        self.grace = rng.choice([1, 20])
        self.budget = self.eof + self.grace + rng.choice([50, 150])
        # Short enough to expire inside some cases, starting cleanup unasked.
        self.lease = rng.choice([60, 400])
        self.child = rng.choice(CHILDREN)
        # A third of the cases never grant credit, so any raw data is a failure.
        self.withhold_credit = rng.random() < 0.33
        # Some cases fill the helper's stdin queue for a child that never reads.
        self.flood = rng.random() < 0.15
        if self.flood:
            self.child = ["/bin/sleep", "30"]
            self.cap = rng.choice([4096, 65536])
        self.credits = 0
        self.credit_outstanding = False
        self.credit_ahead = False
        self.data_packets = 0
        self.data_sequence = 0
        self.write_sequence = 0
        self.output = bytearray()
        self.kinds = []
        self.token = None
        self.pid = None
        self.eof_seen = False

    def describe(self):
        return (f"group={self.group} cap={self.cap} eof={self.eof} grace={self.grace} lease={self.lease} "
                f"budget={self.budget} child={self.child} packets={''.join(self.kinds)}")

    def start(self):
        argv = [HELPER, "2", str(int(self.group)), str(int(self.rng.random() < 0.5)), str(self.eof),
                str(self.grace), str(self.budget), str(self.lease), "50", str(self.cap), "1000",
                "--", *self.child]
        self.proc = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=subprocess.PIPE, bufsize=0)
        for stream in (self.proc.stdin, self.proc.stdout):
            flags = fcntl.fcntl(stream.fileno(), fcntl.F_GETFL)
            fcntl.fcntl(stream.fileno(), fcntl.F_SETFL, flags | os.O_NONBLOCK)

    def send(self, data):
        """Best effort: the helper may have stopped reading or already exited."""
        view = memoryview(data)
        cutoff = time.monotonic() + 0.2
        while view and time.monotonic() < cutoff:
            try:
                view = view[os.write(self.proc.stdin.fileno(), view):]
            except BlockingIOError:
                self.pump(0.01)
            except (BrokenPipeError, OSError):
                return

    def pump(self, timeout):
        if self.eof_seen:
            return
        if select.select([self.proc.stdout], [], [], timeout)[0]:
            try:
                data = os.read(self.proc.stdout.fileno(), 65536)
            except BlockingIOError:
                return
            if not data:
                self.eof_seen = True
            self.output.extend(data)
            self.parse()

    def parse(self):
        while len(self.output) >= 4:
            size = struct.unpack(">I", self.output[:4])[0]
            if size < 2 or size > CHUNK + 18:
                raise Failure(f"helper sent a packet of {size} bytes")
            if len(self.output) < size + 4:
                return
            body = bytes(self.output[4:size + 4])
            del self.output[:size + 4]
            if body[0] != 2:
                raise Failure(f"helper sent protocol version {body[0]}")
            kind, body = chr(body[1]), body[2:]
            self.kinds.append(kind)
            if kind not in "SDWOFRE":
                raise Failure(f"helper sent unknown packet {kind!r}")
            if len(self.kinds) == 1 and kind != "S":
                raise Failure(f"first packet was {kind!r}")
            if kind == "S":
                if len(self.kinds) != 1:
                    raise Failure("a second start packet")
                self.token, self.pid = struct.unpack(">QI", body[:12])
            elif struct.unpack(">Q", body[:8])[0] != self.token:
                raise Failure(f"{kind} packet with a foreign token")
            if kind == "D":
                sequence = struct.unpack(">Q", body[8:16])[0]
                self.data_packets += 1
                if sequence != self.data_sequence + 1 or not 1 <= len(body) - 16 <= CHUNK:
                    raise Failure(f"data packet {sequence} after {self.data_sequence}, {len(body) - 16} bytes")
                self.data_sequence = sequence
                # The credit that produced this packet is spent, unless one for
                # the packet after it was already sent.
                self.credit_outstanding, self.credit_ahead = self.credit_ahead, False
                if self.data_packets > self.credits:
                    raise Failure(f"{self.data_packets} data packets for {self.credits} credits")
            elif len(body) != BODY_SIZES[kind]:
                raise Failure(f"{kind} packet body of {len(body)} bytes")

    def command(self):
        rng, token = self.rng, self.token
        roll = rng.random()
        if roll < 0.22 and self.withhold_credit:
            return packet(b"H", token)
        if roll < 0.22:
            sequence = rng.choice([self.data_sequence, self.data_sequence, 0, self.data_sequence + 1, rng.getrandbits(64)])
            # The helper accepts one credit at a time, for the sequence it last
            # sent (0 before any data). With a credit outstanding it may
            # already have sent the next packet, unread here, so a credit for
            # that sequence can be valid; nothing else can.
            if sequence == self.data_sequence and not self.credit_outstanding:
                self.credits += 1
                self.credit_outstanding = True
            elif (sequence == self.data_sequence + 1 and self.credit_outstanding
                  and not self.credit_ahead):
                self.credits += 1
                self.credit_ahead = True
            return packet(b"A", token, struct.pack(">Q", sequence))
        if roll < 0.44:
            size = rng.choice([0, 1, self.cap - 1, self.cap, self.cap + 1, rng.randrange(0, self.cap + 4)])
            self.write_sequence += rng.choice([1, 1, 1, 0, 2])
            sequence = rng.choice([self.write_sequence, self.write_sequence, 0, rng.getrandbits(64)])
            return packet(b"I", token, struct.pack(">Q", sequence) + rng.randbytes(max(0, size)))
        if roll < 0.60:
            return packet(rng.choice([b"H", b"H", b"F", b"C", b"X", b"Q"]), token)
        if roll < 0.66:
            return packet(rng.choice([b"H", b"C", b"I"]), token ^ (1 << rng.randrange(64)), rng.randbytes(rng.choice([0, 8])))
        if roll < 0.72:
            return packet(rng.choice([b"H", b"C"]), token, version=rng.choice([0, 1, 3, 255]))
        if roll < 0.78:
            return packet(bytes([rng.randrange(256)]), token, rng.randbytes(rng.randrange(0, 24)))
        if roll < 0.84:
            return packet(rng.choice([b"C", b"X", b"Q", b"F", b"H"]), token, rng.randbytes(rng.randrange(1, 12)))
        if roll < 0.90:
            return struct.pack(">I", rng.choice([0, 1, 9, self.cap + 19, self.cap + 4096, 0x7FFFFFFF, 0xFFFFFFFF]))
        if roll < 0.95:
            whole = packet(b"I", token, struct.pack(">Q", self.write_sequence + 1) + rng.randbytes(rng.randrange(1, 64)))
            return whole[:rng.randrange(1, len(whole))]
        return rng.randbytes(rng.randrange(1, 64))

    def run(self):
        self.start()
        try:
            cutoff = time.monotonic() + 3
            while self.token is None and not self.eof_seen and time.monotonic() < cutoff:
                self.pump(0.05)
            if self.token is None:
                raise Failure("no start packet")
            if self.flood:
                # Past the child's pipe buffer and then past the write cap.
                for _ in range(2 + (262144 + self.cap) // self.cap):
                    self.write_sequence += 1
                    size = self.rng.choice([self.cap, self.cap, self.cap - 1, 1])
                    body = struct.pack(">Q", self.write_sequence) + self.rng.randbytes(size)
                    self.send(packet(b"I", self.token, body))
                    self.pump(0)
            for _ in range(self.rng.randrange(0, 40)):
                self.send(self.command())
                self.pump(self.rng.choice([0, 0, 0.001, 0.02]))
            # Half the cases end with the owner's control stream closing.
            if self.rng.random() < 0.5:
                self.proc.stdin.close()
            else:
                self.send(packet(b"Q", self.token))
            # A command cut short can swallow the quit, leaving the owner lease
            # to start cleanup: lease, cleanup budget, the 50 ms retention and
            # generous scheduling slack.
            cutoff = time.monotonic() + (self.lease + self.budget) / 1000 + 3
            while self.proc.poll() is None and time.monotonic() < cutoff:
                self.pump(0.02)
            if self.proc.poll() is None:
                raise Failure("helper did not exit within its budgets")
            while not self.eof_seen:
                self.pump(0.2)
            stderr = self.proc.stderr.read() or b""
            if self.proc.returncode not in (0, 3):
                raise Failure(f"helper exit status {self.proc.returncode}: {stderr[-2000:]!r}")
            if b"Sanitizer" in stderr or b"runtime error" in stderr:
                raise Failure(f"sanitizer report: {stderr[-4000:]!r}")
            cutoff = time.monotonic() + 3
            while alive(self.pid) and time.monotonic() < cutoff:
                time.sleep(0.01)
            if alive(self.pid):
                # The helper signals its child before it gives up, so the child
                # is gone whether or not the helper saw it exit.
                raise Failure(f"child {self.pid} outlived the helper (status {self.proc.returncode})")
        finally:
            if self.proc.poll() is None:
                self.proc.kill()
            for stream in (self.proc.stdin, self.proc.stdout, self.proc.stderr):
                try:
                    stream.close()
                except OSError:
                    pass
            self.proc.wait()
            if self.pid and alive(self.pid):
                try:
                    os.kill(self.pid, 9)
                except OSError as error:
                    if error.errno != errno.ESRCH:
                        raise


def startup_arguments(rng):
    """Random argument vectors: the helper refuses them or runs, never crashes."""
    words = ["2", "0", "1", "-1", "", "x", "60001", "4294967296", "99999999999999999999", "--", "/bin/cat", "50", "100"]
    argv = [HELPER] + [rng.choice(words) for _ in range(rng.randrange(0, 16))]
    proc = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        proc.stdin.close()
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        raise Failure(f"helper did not exit for arguments {argv[1:]}")
    stderr = proc.stderr.read()
    proc.stdout.close()
    proc.stderr.close()
    if proc.returncode < 0 or b"Sanitizer" in stderr or b"runtime error" in stderr:
        raise Failure(f"arguments {argv[1:]} gave status {proc.returncode}: {stderr[-2000:]!r}")


def main():
    for number in range(CASES):
        rng = random.Random(f"{SEED}:{number}")
        try:
            if number % 10 == 9:
                startup_arguments(rng)
                continue
            case = Case(rng)
            case.run()
        except Failure as failure:
            detail = "" if number % 10 == 9 else case.describe()
            print(f"FUZZ FAILURE seed={SEED} case={number}: {failure}\n{detail}", file=sys.stderr)
            return 1
    print(f"fuzzed {CASES} cases, seed {SEED}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
