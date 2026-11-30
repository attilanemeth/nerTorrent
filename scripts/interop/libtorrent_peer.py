"""One libtorrent seeder or leecher, controlled by interop.py."""

import argparse
from pathlib import Path
import signal
import time

import libtorrent as lt

from fixtures import validate_metadata

LOOPBACK = "127.0.0.1"


def session_settings(transport="tcp"):
    utp = transport == "utp"
    alert_mask = lt.alert.category_t.error_notification
    if utp:
        alert_mask |= lt.alert.category_t.status_notification
    return {
        "listen_interfaces": f"{LOOPBACK}:0",
        "outgoing_interfaces": LOOPBACK,
        "enable_dht": False,
        "enable_lsd": False,
        "enable_upnp": False,
        "enable_natpmp": False,
        "enable_ip_notifier": False,
        "enable_incoming_tcp": not utp,
        "enable_outgoing_tcp": not utp,
        "enable_incoming_utp": utp,
        "enable_outgoing_utp": utp,
        "in_enc_policy": int(lt.enc_policy.pe_disabled),
        "out_enc_policy": int(lt.enc_policy.pe_disabled),
        "max_pex_peers": 0,
        "alert_mask": int(alert_mask),
    }


def run(torrent_path, save_dir, peer_port, max_peers=None, *, transport="tcp", allow_v2_only=False):
    torrent = validate_metadata(lt, torrent_path.read_bytes(), allow_v2_only=allow_v2_only)
    # A zero session flag mask omits the default plugins, including ut_pex.
    settings = session_settings(transport)
    if max_peers is not None:
        settings["connections_limit"] = max_peers
    session = lt.session(settings, 0)
    ip_filter = lt.ip_filter()
    ip_filter.add_rule("0.0.0.0", "255.255.255.255", 1)
    ip_filter.add_rule("::", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", 1)
    ip_filter.add_rule(LOOPBACK, LOOPBACK, 0)
    session.set_ip_filter(ip_filter)

    params = lt.add_torrent_params()
    params.ti = torrent
    params.save_path = str(save_dir)
    flags = lt.torrent_flags
    params.flags &= ~(flags.auto_managed | flags.paused)
    params.flags |= (
        flags.apply_ip_filter | flags.disable_dht | flags.disable_lsd | flags.disable_pex
    )
    handle = session.add_torrent(params)
    if peer_port is not None:
        handle.connect_peer((LOOPBACK, peer_port))

    wait_for_completion(session, handle, seeder=peer_port is None, transport=transport)


def wait_for_completion(session, handle, *, seeder, transport="tcp"):
    ready = False
    previous_state = None
    utp_port = None
    while True:
        for alert in session.pop_alerts():
            print(alert.message())
            if (transport == "utp" and isinstance(alert, lt.listen_succeeded_alert)
                    and alert.socket_type == lt.socket_type_t.utp
                    and str(alert.address) == LOOPBACK):
                utp_port = alert.port
        status = handle.status()
        if status.errc.value():
            raise RuntimeError(status.errc.message())
        if status.state != previous_state:
            print(f"{status.state}: {status.progress:.1%}")
            previous_state = status.state
        if status.is_seeding:
            if not seeder:
                # Session teardown waits on outstanding libtorrent disk work.
                return
            port = utp_port if transport == "utp" else session.listen_port()
            if not ready and session.is_listening() and port:
                print(f"NT_INTEROP_READY {LOOPBACK}:{port}")
                ready = True
        time.sleep(0.1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("torrent", type=Path)
    parser.add_argument("save_dir", type=Path)
    parser.add_argument("--peer-port", type=int, metavar="PORT")
    parser.add_argument("--max-peers", type=int, metavar="COUNT")
    parser.add_argument("--transport", choices=("tcp", "utp"), default="tcp")
    parser.add_argument("--allow-v2-only", action="store_true")
    args = parser.parse_args()
    if args.peer_port is not None and not 1 <= args.peer_port <= 65535:
        parser.error("--peer-port must be in 1..65535")
    if args.max_peers is not None and args.max_peers < 1:
        parser.error("--max-peers must be positive")
    run(args.torrent, args.save_dir, args.peer_port, args.max_peers,
        transport=args.transport, allow_v2_only=args.allow_v2_only)


def terminate(signum, _frame):
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    main()
