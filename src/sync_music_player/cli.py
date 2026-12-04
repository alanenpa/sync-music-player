from argparse import ArgumentParser
import asyncio
import logging
from pathlib import Path
import sys
import time

from sync_music_player.etcd_playback import DEFAULT_KEY
from sync_music_player.node import DEFAULT_LEAD_TIME, DEFAULT_SYNC_INTERVAL, MusicSyncNode


def parse_peers(specs):
    peers = {}
    for spec in specs:
        peer_id, peer_addr = spec.split("=", 1) if "=" in spec else (spec, spec)
        if not peer_id.strip() or not peer_addr.strip():
            raise ValueError(f"Invalid peer '{spec}': expected 'node_id=host:port'.")
        peers[peer_id.strip()] = peer_addr.strip()
    return peers


async def run(node):
    commands = "Commands: play <file>, stop, status, quit"
    try:
        await node.start()
        print(commands)
        while True:
            try:
                # Read user input without blocking the event loop
                line = (await asyncio.to_thread(input, f"[{node.node_id}]> ")).strip()
            except EOFError:
                await asyncio.Future()  # In case of ctrl + D or uninteractive terminal, wait for a signal to exit gracefully

            parts = line.split(maxsplit=1)
            if not parts:
                continue
            cmd = parts[0].lower()

            if cmd in ("quit", "exit"):
                break
            if cmd == "status":
                endpoint = node.watching_endpoint
                watch = f"watching via {endpoint}" if endpoint else "connecting"
                print(f"Node '{node.node_id}' | role={node.role} | etcd {watch} | key={node.etcd_key}")
                if node.role == "follower":
                    if node.last_clock_sync is None:
                        print(f"  Clock: waiting for a successful ping to {node.leader_id}")
                    else:
                        age = time.monotonic() - node.last_clock_sync
                        print(
                            f"  Clock: leader={node.leader_id} offset={node.clock.offset_s * 1000:+.1f} ms "
                            f"RTT={node.clock.last_rtt_s * 1000:.1f} ms "
                            f"estimated error=±{node.clock.error_bound_s * 1000:.1f} ms, "
                            f"last synced {age:.1f}s ago"
                        )
                for peer_id, health in (await node.check_peers()).items():
                    print(f"  - {peer_id}: {health}")
            elif cmd == "play" and len(parts) >= 2:
                try:
                    revision = await node.publish_play(parts[1])
                    print(f"Play published to etcd at revision {revision}.")
                except Exception as exc:
                    print(f"Play failed: {exc}")
            elif cmd == "stop" and len(parts) == 1:
                try:
                    revision = await node.publish_stop()
                    print(f"Stop published to etcd at revision {revision}.")
                except Exception as exc:
                    print(f"Stop failed: {exc}")
            else:
                print(commands)
    finally:
        await node.shutdown()


def main():
    parser = ArgumentParser(prog="sync-music-player", description="Synchronized music player using etcd over gRPC.")
    parser.add_argument("--id", required=True, help="Unique node ID (e.g., node-1).")
    parser.add_argument("--role", choices=["leader", "follower"], default="follower",
                        help="Manually assigned playback role (default: follower).")
    parser.add_argument("--leader-id", help="Leader's node ID from --peers (required for followers).")
    parser.add_argument("--listen", required=True, help="Listen address for direct clock sync and peer health checks.")
    parser.add_argument("--peers", nargs="*", default=[], help="Direct peers in 'id=host:port' form.")
    parser.add_argument("--etcd-endpoints", required=True, nargs="+", metavar="HOST:PORT", help="etcd v3 client endpoints.")
    parser.add_argument("--etcd-key", default=DEFAULT_KEY, help="Shared etcd key for this playback group.")
    parser.add_argument("--no-audio", action="store_true", help="Disable pygame audio initialization.")
    parser.add_argument("--audio-latency-ms", type=float, default=0.0, help="Local audio output latency in milliseconds.")
    parser.add_argument("--lead-time", type=float, default=DEFAULT_LEAD_TIME, help="Seconds before playback starts (default: 5).")
    parser.add_argument("--sync-interval", type=float, default=DEFAULT_SYNC_INTERVAL,
                        help="Seconds between clock sync rounds (default: 30).")
    args = parser.parse_args()

    if not args.etcd_key.strip():
        parser.error("--etcd-key must not be blank")

    try:
        peers = parse_peers(args.peers)
        node = MusicSyncNode(
            args.id, args.listen, peers, etcd_endpoints=args.etcd_endpoints, role=args.role,
            leader_id=args.leader_id, no_audio=args.no_audio, etcd_key=args.etcd_key,
            lead_time=args.lead_time, sync_interval=args.sync_interval,
            audio_latency_s=args.audio_latency_ms / 1000,
        )
    except ValueError as exc:
        parser.error(str(exc))

    Path("logs").mkdir(exist_ok=True)
    log_path = Path("logs") / f"{args.id}.log"
    logging.basicConfig(filename=log_path, level=logging.INFO, format="%(levelname)s: %(message)s")
    print(f"Logging to {log_path}")

    try:
        asyncio.run(run(node))
    except KeyboardInterrupt:
        sys.exit(0)
