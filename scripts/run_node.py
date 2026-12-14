"""Start a player and its etcd voter using a shared seed configuration."""

import argparse
from contextlib import suppress
from ipaddress import ip_address
import json
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import tomllib

from sync_music_player.cli import add_player_options
from sync_music_player.config import (
    DEFAULT_ETCD_CLIENT_PORT,
    DEFAULT_ETCD_PEER_PORT,
    DEFAULT_LOGS_DIR,
    DEFAULT_PLAYER_PORT,
    LAUNCHER_STARTUP_TIMEOUT,
)
from sync_music_player.node import _check_finite

ROOT = Path(__file__).resolve().parents[1]


def parse_address(value):
    host, _, port = value.rpartition(":")
    if not re.fullmatch(r"[A-Za-z0-9.-]+", host) or not port.isdecimal() or not 1 <= int(port) <= 65535:
        raise ValueError(f"Expected an IPv4 address or host name and port, got {value!r}.")
    return host, int(port)


def routed_address(endpoint):
    host, port = parse_address(endpoint)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.connect((host, port))
        return sock.getsockname()[0]


def is_loopback(host):
    try:
        return ip_address(host).is_loopback
    except ValueError:
        return host.lower() == "localhost"


def is_wildcard(host):
    if host == "*":
        return True
    with suppress(ValueError):
        return ip_address(host).is_unspecified
    return False


def active_data_root(base, marker, cluster):
    if marker.is_file():
        selection = json.loads(marker.read_text())
        if selection["cluster"] == cluster:
            name = selection["directory"]
            if not re.fullmatch(r"demo-[a-zA-Z0-9_]+", name) or not (base / name).is_dir():
                raise RuntimeError("The active demo directory is missing. Start the seed with --fresh.")
            return base / name, f"{cluster['cluster_token']}-{name}"
    return base, cluster["cluster_token"]


def check_local_ports(addresses):
    for address in addresses:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                listener.bind(parse_address(address))
                listener.listen(1)
            except OSError as exc:
                raise RuntimeError(f"Cannot listen on {address}: {exc.strerror}. Check for an older launcher.") from exc


class MembershipError(RuntimeError):
    pass


class EtcdControl:
    def __init__(self, executable):
        self.executable = executable

    def call(self, endpoint, *command):
        result = subprocess.run(
            [self.executable, f"--endpoints={endpoint}", "--dial-timeout=2s",
             "--command-timeout=3s", "--write-out=json", *command],
            capture_output=True, text=True, timeout=5,
        )
        if result.returncode:
            lines = result.stderr.strip().splitlines()
            raise MembershipError(lines[-1] if lines else "etcdctl failed")
        return json.loads(result.stdout)

    def wait_for(self, endpoint, operation, *, process=None):
        deadline = time.monotonic() + LAUNCHER_STARTUP_TIMEOUT
        last_error = None
        while time.monotonic() < deadline:
            if process is not None and process.poll() is not None:
                raise RuntimeError(f"Local etcd exited with status {process.returncode}; see its log.")
            try:
                result = operation()
                if result is not None:
                    if process is not None and process.poll() is not None:
                        raise RuntimeError(f"Local etcd exited with status {process.returncode}; see its log.")
                    return result
            except (MembershipError, subprocess.TimeoutExpired) as exc:
                last_error = exc
            time.sleep(1)
        detail = f" ({last_error})" if last_error else ""
        raise RuntimeError(f"etcd membership operation timed out via {endpoint}{detail}.")

    def join(self, endpoint, node_id, peer_url):
        attempted_add = False

        def find_or_add():
            nonlocal attempted_add
            snapshot = self.call(endpoint, "member", "list")
            members = snapshot["members"]
            for member in members:
                if peer_url in member["peerURLs"]:
                    if (member.get("name") or node_id) != node_id:
                        raise RuntimeError(f"{peer_url} already belongs to {member['name']!r}.")
                    if not member.get("isLearner"):
                        raise RuntimeError("This address already belongs to a voter. Restart it with its saved data.")
                    return snapshot["header"]["cluster_id"], member["ID"], members, attempted_add
                if member.get("name") == node_id:
                    raise RuntimeError(f"{node_id!r} already has a different etcd peer address.")
            if any(member.get("isLearner") for member in members):
                return None
            print(f"Registering {node_id} as a learner via {endpoint}...", flush=True)
            # If add times out, the next iteration checks membership before trying again.
            attempted_add = True
            response = self.call(endpoint, "member", "add", node_id, "--learner", f"--peer-urls={peer_url}")
            return response["header"]["cluster_id"], response["member"]["ID"], response["members"], True

        return self.wait_for(endpoint, find_or_add)

    def remove_member(self, endpoint, member_id):
        self.call(endpoint, "member", "remove", f"{member_id:x}")

    def promote_local(self, endpoint, peer_url):
        members = self.call(endpoint, "member", "list")["members"]
        local = next((member for member in members if peer_url in member["peerURLs"]), None)
        if local is None:
            raise RuntimeError(f"The local etcd peer {peer_url} is missing from the cluster.")
        if local.get("isLearner"):
            self.call(endpoint, "member", "promote", f"{local['ID']:x}")
        return True


def stop_process(process):
    if process is not None and process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def _load_cluster_args(args):
    with args.config.open("rb") as file:
        config = tomllib.load(file)
    for node_id in (args.id, config["seed_id"]):
        if not isinstance(node_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", node_id):
            raise ValueError(f"Invalid node ID: {node_id!r}.")
    seed = config["seed_endpoint"]
    seed_host, seed_port = parse_address(seed)
    endpoint = args.join or seed
    parse_address(endpoint)
    token = config["cluster_token"]
    if not isinstance(token, str) or not token.strip():
        raise ValueError("cluster_token must be a non-empty string.")
    bootstrap = args.id == config["seed_id"] and args.join is None
    host = args.host or (seed_host if bootstrap else routed_address(endpoint))
    if is_wildcard(host):
        raise ValueError("Use a reachable IPv4 address or host name, not a wildcard address.")
    client_port = args.client_port if args.client_port is not None else (
        seed_port if bootstrap else DEFAULT_ETCD_CLIENT_PORT
    )
    if bootstrap and (host != seed_host or client_port != seed_port):
        raise ValueError("The seed's advertised host and client port must match seed_endpoint.")
    client, peer, player_address = (
        f"{host}:{port}" for port in (client_port, args.peer_port, args.player_port)
    )
    for address in (client, peer, player_address):
        parse_address(address)
    if len({client, peer, player_address}) != 3:
        raise ValueError("The client, peer, and player ports must be different.")
    local_demo = is_loopback(seed_host) and is_loopback(host)
    if args.fresh and not (bootstrap and local_demo):
        raise ValueError("--fresh is for the seed of a local loopback demo.")
    if not isinstance(args.etcd_key, str) or not args.etcd_key.strip():
        raise ValueError("--etcd-key must not be blank.")
    _check_finite(args.lead_time, "--lead-time")
    _check_finite(args.sync_interval, "--sync-interval")
    _check_finite(args.audio_latency_ms, "--audio-latency-ms", allow_zero=True)
    cluster_config = {"seed_id": config["seed_id"], "seed_endpoint": seed, "cluster_token": token}
    return endpoint, bootstrap, client, peer, player_address, local_demo, token, cluster_config
def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=ROOT / "cluster.toml")
    parser.add_argument("--id", required=True, help="Unique node ID. The configured seed ID creates the cluster.")
    parser.add_argument("--join", help="Override the existing etcd endpoint used to join.")
    parser.add_argument("--host", help="Override the local advertised IPv4 address or host name.")
    parser.add_argument(
        "--client-port", type=int,
        help=f"Defaults to the seed's configured port or {DEFAULT_ETCD_CLIENT_PORT}.",
    )
    parser.add_argument("--peer-port", type=int, default=DEFAULT_ETCD_PEER_PORT)
    parser.add_argument("--player-port", type=int, default=DEFAULT_PLAYER_PORT)
    data = parser.add_mutually_exclusive_group()
    data.add_argument("--data-root", type=Path, help="Override the saved local demo or default data directory.")
    data.add_argument("--fresh", action="store_true", help="Create a new local demo data directory on the seed.")
    add_player_options(parser)
    args = parser.parse_args()
    try:
        endpoint, bootstrap, client, peer, player_address, local_demo, token, cluster_config = _load_cluster_args(args)
    except (OSError, KeyError, TypeError, ValueError, AttributeError) as exc:
        parser.error(f"Invalid cluster configuration: {exc}")

    etcd, etcdctl = shutil.which("etcd"), shutil.which("etcdctl")
    if etcd is None or etcdctl is None:
        parser.error("Install etcd and etcdctl and make them available on PATH.")
    control = EtcdControl(etcdctl)
    base = ROOT / ".etcd-data"
    marker = base / ".active-demo"
    peer_url, client_url = f"http://{peer}", f"http://{client}"

    def interrupt(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    member = player = data_dir = expected_member = None
    had_wal = added_learner = promoted = False
    log_path = ROOT / DEFAULT_LOGS_DIR / f"etcd-{args.id}.log"
    log_path.parent.mkdir(exist_ok=True)
    try:
        check_local_ports((client, peer, player_address))
        if args.fresh:
            base.mkdir(exist_ok=True)
            data_root = Path(tempfile.mkdtemp(prefix="demo-", dir=base))
            token = f"{token}-{data_root.name}"
        elif args.data_root is not None:
            data_root = args.data_root.resolve()
        elif local_demo:
            data_root, token = active_data_root(base, marker, cluster_config)
        else:
            data_root = base
        data_dir = data_root / args.id
        had_wal = (data_dir / "member" / "wal").is_dir()
        boot_marker = data_root / f".{args.id}.bootstrapped"
        member_cmd = [
            etcd, "--name", args.id, "--data-dir", str(data_dir),
            "--listen-client-urls", client_url, "--advertise-client-urls", client_url,
            "--listen-peer-urls", peer_url, "--initial-advertise-peer-urls", peer_url,
        ]
        expected_cluster = None
        if not had_wal:
            if bootstrap:
                if boot_marker.exists():
                    raise RuntimeError(f"This seed was already started; restore its data at {data_dir}.")
                cluster = f"{args.id}={peer_url}"
                initial_state = "new"
            else:
                if client == endpoint:
                    raise RuntimeError("The joining member needs a client address different from its seed.")
                print(f"Looking for the existing cluster via {endpoint}...", flush=True)
                expected_cluster, expected_member, entries, added_learner = control.join(endpoint, args.id, peer_url)
                cluster = ",".join(
                    f"{args.id if entry['ID'] == expected_member else entry.get('name', '')}={url}"
                    for entry in entries for url in entry["peerURLs"]
                )
                initial_state = "existing"
            member_cmd.extend(("--initial-cluster", cluster, "--initial-cluster-state", initial_state,
                               "--initial-cluster-token", token))

        with log_path.open("ab") as log:
            member = subprocess.Popen(member_cmd, cwd=ROOT, stdout=log, stderr=log, start_new_session=True)
        print(f"etcd member {args.id}: PID {member.pid} ({log_path})", flush=True)

        def finish_join():
            if expected_member is not None:
                header = control.call(client, "endpoint", "status")[0]["Status"]["header"]
                if (header["cluster_id"], header["member_id"]) != (expected_cluster, expected_member):
                    raise RuntimeError(f"etcd at {client} does not match the member registered through {endpoint}.")
                return control.promote_local(endpoint, peer_url)
            try:
                return control.promote_local(client, peer_url)
            except (MembershipError, subprocess.TimeoutExpired):
                if client == endpoint:
                    raise
                # Learners may reject membership RPCs. Promote through an existing voter.
                return control.promote_local(endpoint, peer_url)

        if had_wal:
            print(
                f"Waiting for etcd quorum to restart {args.id} "
                "(start another voter if this is a multi-node cluster)...",
                flush=True,
            )
        control.wait_for(endpoint, finish_join, process=member)
        promoted = True
        members = control.wait_for(client, lambda: control.call(client, "member", "list")["members"],
                                   process=member)
        if bootstrap:
            boot_marker.touch()
        if args.fresh:
            pending = data_root / ".activate"
            pending.write_text(json.dumps({"cluster": cluster_config, "directory": data_root.name}))
            pending.replace(marker)
        print(f"Using etcd data root: {data_root}", flush=True)
        endpoints = dict.fromkeys([
            client,
            *(url.removeprefix("http://") for entry in members for url in entry.get("clientURLs", [])),
        ])
        player_cmd = [
            sys.executable, "-c", "from sync_music_player.cli import main; main()",
            "--id", args.id, "--listen", player_address, "--etcd-endpoints", *endpoints,
            "--etcd-key", args.etcd_key,
            "--audio-latency-ms", str(args.audio_latency_ms),
            "--lead-time", str(args.lead_time),
            "--sync-interval", str(args.sync_interval),
        ]
        if args.no_audio:
            player_cmd.append("--no-audio")
        player = subprocess.Popen(player_cmd, cwd=ROOT)
        return player.wait()
    except KeyboardInterrupt:
        return 130
    except (OSError, RuntimeError, ValueError, KeyError) as exc:
        print(f"Could not start {args.id}: {exc}", file=sys.stderr)
        return 1
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        stop_process(player)
        stop_process(member)
        if added_learner and not promoted and expected_member is not None:
            with suppress(MembershipError, subprocess.TimeoutExpired, OSError):
                control.remove_member(endpoint, expected_member)
            if not had_wal and data_dir is not None and data_dir.exists():
                shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
