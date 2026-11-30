"""Drive an isolated qBittorrent-nox instance over its authenticated loopback WebUI."""

from base64 import b64encode
import hashlib
import http.client
from http.cookies import SimpleCookie
import json
from pathlib import Path
import secrets
import socket
from urllib.parse import urlencode

from interop import HOST, LOOPBACK_DEVICE

REFRESH_MS = 100
RESPONSE_LIMIT = 1024 * 1024
COMPLETE_STATES = {"uploading", "stalledUP", "queuedUP", "forcedUP", "stoppedUP", "pausedUP"}
ACTIVE_DOWNLOAD_STATES = {"downloading", "stalledDL", "forcedDL"}


def web_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind((HOST, 0))
        return listener.getsockname()[1]


def web_password_hash(password):
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha512", password.encode("ascii"), salt, 100_000, dklen=64)
    return b":".join((b64encode(salt), b64encode(digest))).decode("ascii")


def write_profile(root, name, password, peer_limit, loopback, system):
    config = root / f"qBittorrent_{name}" / "config"
    config.mkdir(parents=True)
    suffix = ".ini" if system == "Darwin" else ".conf"
    webui = {
        "Address": HOST, "UseUPnP": "false", "LocalHostAuth": "true",
        "Password_PBKDF2": f'"@ByteArray({web_password_hash(password)})"',
    }
    discovery = "false" if loopback else "true"
    session = {
        "DHTEnabled": discovery, "LSDEnabled": "false", "PeXEnabled": discovery,
        "Interface": LOOPBACK_DEVICE if loopback else "",
        "InterfaceAddress": HOST if loopback else "",
        "Port": 0, "BTProtocol": 1, "Encryption": 2, "MaxConnections": peer_limit,
        "MaxConnectionsPerTorrent": peer_limit, "RefreshInterval": REFRESH_MS,
        "TempPathEnabled": "false", "Preallocation": "false",
        "AddExtensionToIncompleteFiles": "false", "DisableAutoTMMByDefault": "true",
        "QueueingSystemEnabled": "false",
    }
    # qBittorrent 5.1 uses Preferences/WebUI, while newer 5.x uses WebUI directly.
    lines = ["[Preferences]", *(f"WebUI\\{key}={value}" for key, value in webui.items()),
             "[WebUI]", *(f"{key}={value}" for key, value in webui.items()),
             "[Network]", "PortForwardingEnabled=false",
             "[BitTorrent]", *(f"Session\\{key}={value}" for key, value in session.items())]
    (config / f"qBittorrent{suffix}").write_text("\n".join(lines) + "\n", encoding="utf-8")


def multipart_torrent(torrent, download):
    boundary = secrets.token_hex(24)
    fields = {"savepath": str(download), "autoTMM": "false", "stopped": "false",
              "contentLayout": "Original"}
    parts = []
    for key, value in fields.items():
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{key}"\r\n\r\n'
                     f'{value}\r\n'.encode("utf-8"))
    parts.extend([
        f'--{boundary}\r\nContent-Disposition: form-data; name="torrents"; '
        f'filename="{torrent.name}"\r\nContent-Type: application/x-bittorrent\r\n\r\n'.encode("ascii"),
        torrent.read_bytes(), f"\r\n--{boundary}--\r\n".encode("ascii"),
    ])
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


def torrent_added(body):
    if body.strip() == b"Ok.":  # WebAPI before 2.14
        return True
    try:
        result = json.loads(body)
    except ValueError:
        return False
    if not isinstance(result, dict) or result.get("failure_count") != 0:
        return False
    return (result.get("success_count"), result.get("pending_count")) in ((1, 0), (0, 1))


def torrent_status(entries, expected_name):
    if not isinstance(entries, list):
        raise ValueError("invalid qBittorrent torrents/info response")
    if not entries:
        return None
    if len(entries) != 1 or not isinstance(entries[0], dict):
        raise ValueError("unexpected torrent list from isolated qBittorrent profile")
    entry = entries[0]
    torrent_hash = entry.get("hash")
    state = entry.get("state")
    if (entry.get("name") != expected_name or not isinstance(torrent_hash, str)
            or len(torrent_hash) != 40 or any(c not in "0123456789abcdef" for c in torrent_hash)):
        raise ValueError("unexpected torrent identity from qBittorrent")
    if not isinstance(state, str):
        raise ValueError("invalid qBittorrent torrent state")
    if state in {"error", "missingFiles"}:
        raise RuntimeError(f"qBittorrent reported {state}")
    return entry


class QBittorrent:
    def __init__(self, executable, root, peer_limit, loopback, system):
        port = web_port()
        self.port = port
        self.password = secrets.token_urlsafe(32)
        self.cookie = ""
        name = "compare-" + secrets.token_hex(6)
        write_profile(root, name, self.password, peer_limit, loopback, system)
        self.command = [executable, f"--profile={root}", f"--configuration={name}",
                        f"--webui-port={port}", "--confirm-legal-notice"]
        self.expected_preferences = {
            "web_ui_address": HOST, "web_ui_port": port, "web_ui_upnp": False,
            "bypass_local_auth": False, "upnp": False, "lsd": False, "dht": not loopback,
            "pex": not loopback, "bittorrent_protocol": 1, "encryption": 2,
            "max_connec": peer_limit, "max_connec_per_torrent": peer_limit, "dl_limit": 0,
            "up_limit": 0, "refresh_interval": REFRESH_MS, "preallocate_all": False,
            "temp_path_enabled": False, "incomplete_files_ext": False, "queueing_enabled": False,
        }
        if loopback:
            self.expected_preferences.update(current_network_interface=LOOPBACK_DEVICE,
                                             current_interface_address=HOST)

    def request(self, endpoint, timeout, *, form=None, body=None, content_type=None):
        origin = f"http://{HOST}:{self.port}"
        headers = {"Origin": origin, "Referer": origin + "/"}
        if self.cookie:
            headers["Cookie"] = self.cookie
        if form is not None:
            body = urlencode(form).encode("ascii")
            content_type = "application/x-www-form-urlencoded"
        if content_type is not None:
            headers["Content-Type"] = content_type
        connection = http.client.HTTPConnection(HOST, self.port, timeout=min(timeout, 2.0))
        try:
            connection.request("GET" if body is None else "POST", "/api/v2/" + endpoint,
                               body=body, headers=headers)
            with connection.getresponse() as response:
                if response.status not in (200, 202, 204):
                    raise RuntimeError(f"qBittorrent {endpoint} returned HTTP {response.status}")
                data = response.read(RESPONSE_LIMIT + 1)
                if len(data) > RESPONSE_LIMIT:
                    raise ValueError(f"qBittorrent {endpoint} response is too large")
                return data, response.getheader("Set-Cookie")
        finally:
            connection.close()

    def login(self, timeout):
        try:
            body, cookie = self.request("auth/login", timeout,
                                        form={"username": "admin", "password": self.password})
        except ConnectionRefusedError:
            return False
        session = SimpleCookie()
        session.load(cookie or "")
        if body.strip() not in (b"Ok.", b"") or len(session) != 1:
            raise RuntimeError("qBittorrent WebUI refused the isolated profile credentials")
        cookie = next(iter(session.values()))
        self.cookie = f"{cookie.key}={cookie.coded_value}"
        self.password = None
        return True

    def check_preferences(self, timeout):
        raw, _ = self.request("app/preferences", timeout)
        prefs = json.loads(raw)
        if not isinstance(prefs, dict):
            raise ValueError("invalid qBittorrent preferences response")
        mismatched = [key for key, value in self.expected_preferences.items() if prefs.get(key) != value]
        if mismatched:
            raise RuntimeError("qBittorrent did not apply profile settings: " + ", ".join(mismatched))

    def save_version(self, directory: Path, timeout):
        version, _ = self.request("app/version", timeout)
        build, _ = self.request("app/buildInfo", timeout)
        info = {"version": version.decode("utf-8").strip(), "build": json.loads(build)}
        (directory / "qbittorrent-version.json").write_text(json.dumps(info, indent=2) + "\n",
                                                          encoding="utf-8")

    def add_torrent(self, torrent, download, timeout):
        body, content_type = multipart_torrent(torrent, download)
        result, _ = self.request("torrents/add", timeout, body=body, content_type=content_type)
        if not torrent_added(result):
            raise RuntimeError("qBittorrent rejected the torrent")

    def status(self, expected_name, timeout):
        result, _ = self.request("torrents/info", timeout)
        return torrent_status(json.loads(result), expected_name)

    def add_peer(self, torrent_hash, peer_port, timeout):
        raw, _ = self.request("torrents/addPeers", timeout,
                              form={"hashes": torrent_hash, "peers": f"{HOST}:{peer_port}"})
        results = json.loads(raw)
        if not isinstance(results, dict) or results.get(torrent_hash) != {"added": 1, "failed": 0}:
            raise RuntimeError("qBittorrent failed to add the loopback seeder")

    def shutdown(self, timeout):
        # The application can close the connection while handling its shutdown request.
        try:
            self.request("app/shutdown", timeout, form={})
        except http.client.RemoteDisconnected:
            pass
