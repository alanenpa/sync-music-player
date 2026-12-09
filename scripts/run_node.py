"""Start one etcd member and its music player from a shared cluster inventory."""

import argparse
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tomllib


ROOT = Path(__file__).resolve().parents[1]


def read_cluster(path):
    with path.open("rb") as file:
        config = tomllib.load(file)
    token = config["cluster_token"]
    if not isinstance(token, str) or not token.strip():
        raise ValueError("cluster_token must be a non-empty string.")
    nodes = {}
    addresses = set()
    for spec in config["nodes"]:
        node_id = spec["id"]
        host = spec["host"]
        if not isinstance(node_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", node_id) or node_id in nodes:
            raise ValueError(f"Invalid or duplicate node ID: {node_id!r}")
        if not isinstance(host, str) or not re.fullmatch(r"[A-Za-z0-9.-]+", host):
            raise ValueError(f"Use an IPv4 address or host name for {node_id}.")
        node = {}
        for kind in ("client", "peer", "player"):
            port = spec.get(f"{kind}_port", {"client": 2379, "peer": 2380, "player": 6000}[kind])
            if type(port) is not int or not 1 <= port <= 65535:
                raise ValueError(f"Invalid {kind} port for {node_id}.")
            address = f"{host}:{port}"
            if address in addresses:
                raise ValueError(f"Address {address} is used more than once.")
            addresses.add(address)
            node[kind] = address
        nodes[node_id] = node
    if len(nodes) < 3:
        raise ValueError("Configure at least three voting members to tolerate a host failure.")
    return token, nodes


def stop_process(process):
    if process is not None and process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--id", required=True, help="Local node ID from the inventory.")
    parser.add_argument("--data-root", type=Path, default=ROOT / ".etcd-data")
    parser.add_argument("--no-audio", action="store_true")
    args = parser.parse_args()
    try:
        token, nodes = read_cluster(args.config)
        local = nodes[args.id]
    except (OSError, KeyError, TypeError, ValueError) as exc:
        parser.error(f"Invalid cluster inventory: {exc}")
    etcd = shutil.which("etcd")
    if etcd is None:
        parser.error("Install etcd and make it available on PATH.")
    client, peer = f"http://{local['client']}", f"http://{local['peer']}"
    cluster = ",".join(f"{node_id}=http://{node['peer']}" for node_id, node in nodes.items())
    peers = {node_id: node for node_id, node in nodes.items() if node_id != args.id}
    member_cmd = [
        etcd, "--name", args.id, "--data-dir", str(args.data_root.resolve() / args.id),
        "--listen-client-urls", client, "--advertise-client-urls", client,
        "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
        "--initial-cluster", cluster, "--initial-cluster-token", token, "--initial-cluster-state", "new",
    ]
    player_cmd = [
        sys.executable, "-c", "from sync_music_player.cli import main; main()",
        "--id", args.id, "--listen", local["player"],
        "--peers", *(f"{node_id}={node['player']}" for node_id, node in peers.items()),
        "--etcd-endpoints", local["client"], *(node["client"] for node in peers.values()),
    ]
    if args.no_audio:
        player_cmd.append("--no-audio")

    def interrupt(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    member = player = None
    log_path = ROOT / "logs" / f"etcd-{args.id}.log"
    log_path.parent.mkdir(exist_ok=True)
    try:
        with log_path.open("ab") as log:
            member = subprocess.Popen(member_cmd, cwd=ROOT, stdout=log, stderr=log, start_new_session=True)
        print(f"etcd member {args.id}: PID {member.pid} ({log_path})", flush=True)
        player = subprocess.Popen(player_cmd, cwd=ROOT)
        return player.wait()
    except KeyboardInterrupt:
        return 130
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        stop_process(player)
        stop_process(member)


if __name__ == "__main__":
    sys.exit(main())
