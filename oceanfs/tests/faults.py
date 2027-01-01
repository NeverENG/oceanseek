"""Local Linux fault tests. Use a disposable, plaintext MySQL-mode test tenant."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import errno
import os
from pathlib import Path
import select
import socket
from socketserver import BaseRequestHandler, ThreadingTCPServer
import subprocess
import tempfile
from threading import Thread
from time import monotonic
from urllib.parse import urlsplit
from uuid import uuid4


DISCONNECTED = (errno.EIO, errno.ENOTCONN, errno.ECONNABORTED)


class Relay(BaseRequestHandler):
    """Drop one packet on a controlled test connection. Never log packet data."""

    def drop(self, to_db, payload):
        fault = self.server.fault
        stall = False
        if to_db:
            # The first content query on this fresh mount is prepared here.
            if fault == "batch" and payload[:1] == b"\x16":
                self.batch = b"WHERE id IN (" in payload
            self.execute = payload[:1] == b"\x17"  # COM_STMT_EXECUTE
            self.commit = payload == b"\x03COMMIT"
            if not ((fault == "query" and self.execute) or (fault == "commit" and self.commit)):
                return False
        else:
            ack = self.commit and payload[:1] == b"\0"
            stall = (
                fault == "startup"
                or (self.execute and fault in ("reads", "write"))
                or (ack and fault == "late_ack")
            )
            if self.execute and fault == "batch":
                self.server.batch_stalls.append(self.batch)
                stall = True
            if not stall and not (ack and fault == "ack"):
                return False
        if fault not in ("reads", "batch"):
            self.server.fault = None
        if stall:
            # Withhold the response until the client closes or the harness
            # intervenes. Never wait indefinitely on a broken client.
            select.select([self.request], [], [], 5)
        return True

    def handle(self):
        with socket.create_connection(self.server.upstream, timeout=15) as upstream:
            def forward(src, dst, to_db):
                try:
                    with src.makefile("rb") as stream:
                        while header := stream.read(4):
                            payload = stream.read(int.from_bytes(header[:3], "little"))
                            if self.drop(to_db, payload):
                                break
                            dst.sendall(header + payload)
                except OSError:
                    pass
                finally:
                    for sock in (src, dst):
                        try:
                            sock.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass

            self.commit = self.execute = self.batch = False
            reader = Thread(target=forward, args=(upstream, self.request, False))
            reader.start()
            forward(self.request, upstream, True)
            reader.join()


def stalled_batch(relay, mount):
    # READDIRPLUS groups two small siblings. A failed batch must not
    # start a second range read with a fresh deadline.
    assert "tiny" in os.listdir(mount)
    # O_DIRECT isolates one FUSE READ. Buffered I/O can issue another
    # kernel request after a failed readahead.
    fd = os.open(mount / "tiny", os.O_RDONLY | os.O_DIRECT)
    with os.fdopen(fd, "rb", buffering=0) as f:
        relay.batch_stalls = []
        relay.fault = "batch"
        start = monotonic()
        try:
            os.pread(f.fileno(), 4096, 0)
        except OSError as e:
            assert e.errno == errno.ETIMEDOUT, e
        else:
            raise AssertionError("stalled batch succeeded")
        finally:
            relay.fault = None
        elapsed = monotonic() - start
        print(f"small read {elapsed:.3f}s, {len(relay.batch_stalls)} stalled executions", flush=True)
        assert relay.batch_stalls == [True], relay.batch_stalls
        assert os.pread(f.fileno(), 4096, 0) == b"tiny"


def stalled_reads(relay, mount):
    def read(path):
        try:
            with path.open("rb", buffering=0) as f:
                f.read(8192)
        except OSError as e:
            assert e.errno == errno.ETIMEDOUT, e
            return
        raise AssertionError("stalled read succeeded")

    paths = [mount / str(i) for i in range(4)]
    for path in paths:
        path.stat()
    with ThreadPoolExecutor(4) as workers:
        relay.fault = "reads"
        start = monotonic()
        list(workers.map(read, paths))
        elapsed = monotonic() - start
        relay.fault = None
        assert elapsed < 3, elapsed
        assert list(workers.map(Path.read_bytes, paths)) == [b"x" * 8192] * 4
    print(f"four stalled reads {elapsed:.3f}s, all four recovered", flush=True)


def fork_boundary(cli, relay, proxy, mount, name, fault):
    # Only the fork CLI goes through the relay. Keep the parent's descriptor
    # open across the uncertain commit and force it to write again.
    child = name + "-child"
    cli("mount", name, mount)
    try:
        with (mount / "log").open("ab", buffering=0) as log:
            assert log.write(b"A") == 1
            relay.fault = fault
            result = cli("fork", name, child, endpoint=proxy, check=False)
            assert result.returncode and relay.fault is None
            assert log.write(b"B") == 1
        assert (mount / "log").read_bytes() == b"baseAB"
    finally:
        cli("unmount", mount)
    if fault == "commit":
        # The target name must still be free when COMMIT never reached SQL.
        cli("fork", name, child)
    cli("mount", child, mount, "--read-only")
    try:
        expected = b"baseA" if fault == "ack" else b"baseAB"
        assert (mount / "log").read_bytes() == expected
        print(name, "fork", fault, expected, flush=True)
    finally:
        cli("unmount", mount)


def check(binary, relay, source, mount, fault, layered):
    url = os.environ["OCEANFS_TEST_URL"]
    parsed = urlsplit(url)
    relay.upstream = (parsed.hostname, parsed.port or 3306)
    host = f"127.0.0.1:{relay.server_address[1]}"
    user, sep, _ = parsed.netloc.rpartition("@")
    proxy = parsed._replace(netloc=user + sep + host).geturl()
    name = "fault-" + uuid4().hex

    def cli(*args, endpoint=url, check=True):
        env = dict(os.environ, OCEANFS_URL=endpoint, OCEANFS_IO_TIMEOUT_MS="1000")
        return subprocess.run([binary, *args], env=env, check=check, timeout=20,
                              stderr=None if check else subprocess.PIPE)

    renamed = mount / "renamed"
    flags = ["--layered"] if layered else []
    cli("import", *flags, source, name)
    if fault.startswith("fork_"):
        return fork_boundary(cli, relay, proxy, mount, name, fault.removeprefix("fork_"))
    if fault == "write":
        relay.fault = "startup"
        start = monotonic()
        result = cli("mount", name, mount, endpoint=proxy, check=False)
        elapsed = monotonic() - start
        assert result.returncode and b"workspace lookup timed out" in result.stderr
        assert relay.fault is None and elapsed < 3
        print(f"stalled startup {elapsed:.3f}s", flush=True)
    cli("mount", name, mount, endpoint=proxy)
    try:
        if fault == "write":
            stalled_batch(relay, mount)
            stalled_reads(relay, mount)
        fd = os.open(mount / "log", os.O_WRONLY | os.O_APPEND)
        try:
            assert not renamed.exists()
            start = monotonic()
            relay.fault = "ack" if fault == "rename" else fault
            try:
                if fault == "rename":
                    (mount / "log").rename(renamed)
                else:
                    os.write(fd, b"A")
                raise AssertionError("injected operation succeeded")
            except OSError as error:
                if fault == "write":
                    assert error.errno == errno.ETIMEDOUT, error
                else:
                    assert error.errno in DISCONNECTED, error
            elapsed = monotonic() - start
            assert elapsed < 3, elapsed
            assert relay.fault is None, "fault was not triggered"
            try:
                continued = os.write(fd, b"B") == 1
            except OSError as error:
                assert error.errno in DISCONNECTED, error
                continued = False
        finally:
            try:
                os.close(fd)
            except OSError as error:
                assert error.errno in DISCONNECTED
    finally:
        cli("unmount", mount)
    cli("mount", name, mount, "--read-only")
    try:
        assert renamed.exists() == (fault == "rename")
        assert (mount / "log").exists() == (fault != "rename")
        content = (renamed if fault == "rename" else mount / "log").read_bytes()
        print(name, fault, f"{elapsed:.3f}s", continued, content, flush=True)
        assert continued == (fault in ("query", "write"))
        expected = {"query": b"B", "write": b"B", "ack": b"A", "late_ack": b"A"}
        assert content == b"base" + expected.get(fault, b"")
    finally:
        cli("unmount", mount)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--layered", action="store_true")
    args = parser.parse_args()
    with ThreadingTCPServer(("127.0.0.1", 0), Relay) as relay:
        relay.fault = None
        Thread(target=relay.serve_forever, daemon=True).start()
        with tempfile.TemporaryDirectory() as source:
            Path(source, "log").write_bytes(b"base")
            Path(source, "tiny").write_bytes(b"tiny")
            for i in range(4):
                Path(source, str(i)).write_bytes(b"x" * 8192)
            mount = Path(tempfile.mkdtemp())
            faults = ["write", "late_ack", "query", "commit", "ack", "rename"]
            if args.layered:
                faults.extend(["fork_commit", "fork_ack"])
            for fault in faults:
                check(args.binary.resolve(), relay, source, mount, fault, args.layered)
            mount.rmdir()
