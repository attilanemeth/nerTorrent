"""One libtorrent leecher for the approved public Ubuntu scenario."""

import argparse
import os
from pathlib import Path
import platform
import signal
import sys

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(SCRIPTS / "profile"), str(SCRIPTS / "interop")]

from compare_inputs import UBUNTU_ISO, guard_live


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("torrent", type=Path)
    parser.add_argument("save_dir", type=Path)
    parser.add_argument("max_peers", type=int)
    parser.add_argument("--i-understand-this-uses-the-public-network", action="store_true", required=True)
    args = parser.parse_args()
    guard_live(platform.system(), True, os.environ)
    name = UBUNTU_ISO + ".torrent"
    if args.torrent.name not in {name, "peer-only-" + name}:
        parser.error("expected the Ubuntu Desktop torrent prepared by the comparison harness")

    from libtorrent_peer import lt, session_settings, terminate, wait_for_completion

    signal.signal(signal.SIGTERM, terminate)
    # Public swarm: start from libtorrent's defaults rather than the loopback interop
    # settings. Those disable the IP notifier and pin outgoing traffic, which left the
    # session with listen sockets only on loopback and virtual interfaces, so every
    # tracker announce was skipped as unreachable.
    settings = session_settings()
    for key in ("outgoing_interfaces", "enable_ip_notifier", "enable_incoming_utp",
                "enable_outgoing_utp", "in_enc_policy", "out_enc_policy", "max_pex_peers"):
        settings.pop(key, None)
    settings.update(listen_interfaces="0.0.0.0:0,[::]:0", enable_dht=True,
                    connections_limit=args.max_peers)
    session = lt.session(settings)  # keep the default extensions, including PEX
    params = lt.add_torrent_params()
    params.ti = lt.torrent_info(args.torrent.read_bytes())
    params.save_path = str(args.save_dir)
    flags = lt.torrent_flags
    params.flags &= ~(flags.paused | flags.auto_managed)
    handle = session.add_torrent(params)
    wait_for_completion(session, handle, seeder=False)


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError) as error:
        sys.exit(f"compare libtorrent: {error}")
