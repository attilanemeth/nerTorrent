"""Minimal loopback-only HTTP BitTorrent tracker for the closed e2e swarm."""

import socket
import struct
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote_to_bytes, urlparse

SWARMS = {}


def bencode(v):
    if isinstance(v, int):
        return b"i%de" % v
    if isinstance(v, str):
        v = v.encode()
    if isinstance(v, bytes):
        return b"%d:%s" % (len(v), v)
    if isinstance(v, list):
        return b"l" + b"".join(bencode(x) for x in v) + b"e"
    if isinstance(v, dict):
        return b"d" + b"".join(bencode(k) + bencode(v[k]) for k in sorted(v)) + b"e"
    raise TypeError(v)


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        u = urlparse(self.path)
        if u.path != "/announce":
            self.send_error(404)
            return
        raw = {}
        for part in u.query.split("&"):
            if "=" in part:
                k, v = part.split("=", 1)
                raw[k] = unquote_to_bytes(v)
        ih = raw.get("info_hash", b"")
        port = int(raw.get("port", b"0"))
        event = raw.get("event", b"").decode()
        swarm = SWARMS.setdefault(ih, {})
        me = ("127.0.0.1", port)
        if event == "stopped":
            swarm.pop(me, None)
        else:
            swarm[me] = (time.time(), int(raw.get("left", b"1")))
        peers = b"".join(
            socket.inet_aton(ip) + struct.pack(">H", p)
            for (ip, p) in swarm if (ip, p) != me
        )
        seeds = sum(1 for v in swarm.values() if v[1] == 0)
        body = bencode({"interval": 30, "min interval": 5, "peers": peers,
                        "complete": seeds, "incomplete": len(swarm) - seeds})
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 6969
    ThreadingHTTPServer(("127.0.0.1", port), H).serve_forever()
