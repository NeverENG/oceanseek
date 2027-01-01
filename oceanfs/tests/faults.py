"""Local Linux fault tests. Use a disposable, plaintext MySQL-mode test tenant."""

import argparse
import errno
import os
from pathlib import Path
import socket
from socketserver import BaseRequestHandler, ThreadingTCPServer
import subprocess
import tempfile
from threading import Thread
from urllib.parse import urlsplit
from uuid import uuid4


DISCONNECTED = (errno.EIO, errno.ENOTCONN, errno.ECONNABORTED)


class Relay(BaseRequestHandler):
    """Drop one packet on a controlled test connection. Never log packet data."""

    def drop(self, to_db, payload):
        if to_db:
            self.commit = payload == b"\x03COMMIT"
            if self.server.fault == "query":
                return payload[:1] == b"\x17"  # COM_STMT_EXECUTE
            return self.commit and self.server.fault == "commit"
        return self.commit and self.server.fault == "ack" and payload[:1] == b"\0"

    def handle(self):
        with socket.create_connection(self.server.upstream, timeout=15) as upstream:
            def forward(src, dst, to_db):
                try:
                    with src.makefile("rb") as stream:
                        while header := stream.read(4):
                            payload = stream.read(int.from_bytes(header[:3], "little"))
                            if self.drop(to_db, payload):
                                self.server.fault = None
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

            self.commit = False
            reader = Thread(target=forward, args=(upstream, self.request, False))
            reader.start()
            forward(self.request, upstream, True)
            reader.join()


def check(binary, relay, source, mount, fault):
    url = os.environ["OCEANFS_TEST_URL"]
    parsed = urlsplit(url)
    relay.upstream = (parsed.hostname, parsed.port or 3306)
    host = f"127.0.0.1:{relay.server_address[1]}"
    user, sep, _ = parsed.netloc.rpartition("@")
    proxy = parsed._replace(netloc=user + sep + host).geturl()
    name = "fault-" + uuid4().hex

    def cli(*args, endpoint=url):
        subprocess.run(
            [binary, *args], env=dict(os.environ, OCEANFS_URL=endpoint),
            check=True, timeout=20,
        )

    renamed = mount / "renamed"
    cli("import", source, name)
    cli("mount", name, mount, endpoint=proxy)
    try:
        fd = os.open(mount / "log", os.O_WRONLY | os.O_APPEND)
        try:
            assert not renamed.exists()
            relay.fault = "ack" if fault == "rename" else fault
            try:
                if fault == "rename":
                    (mount / "log").rename(renamed)
                else:
                    os.write(fd, b"A")
                raise AssertionError("injected operation succeeded")
            except OSError as error:
                assert error.errno in DISCONNECTED, error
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
        print(name, fault, "next write succeeded", continued, "stored", content, flush=True)
        assert continued == (fault == "query")
        assert content == b"base" + {"query": b"B", "ack": b"A"}.get(fault, b"")
    finally:
        cli("unmount", mount)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    with ThreadingTCPServer(("127.0.0.1", 0), Relay) as relay:
        relay.fault = None
        Thread(target=relay.serve_forever, daemon=True).start()
        with tempfile.TemporaryDirectory() as source:
            Path(source, "log").write_bytes(b"base")
            mount = Path(tempfile.mkdtemp())
            for fault in ("query", "commit", "ack", "rename"):
                check(args.binary.resolve(), relay, source, mount, fault)
            mount.rmdir()
