from argparse import ArgumentParser
import asyncio
import logging
from pathlib import Path
import signal
import sys
import threading
import time

from sync_music_player.audio import list_tracks
from sync_music_player.etcd_playback import DEFAULT_KEY
from sync_music_player.node import DEFAULT_LEAD_TIME, DEFAULT_SYNC_INTERVAL, MusicSyncNode


def parse_peers(specs):
    peers = {}
    for spec in specs:
        peer_id, peer_addr = (part.strip() for part in (spec.split("=", 1) if "=" in spec else (spec, spec)))
        if not peer_id or not peer_addr:
            raise ValueError(f"Invalid peer '{spec}': expected 'node_id=host:port'.")
        peers[peer_id] = peer_addr
    return peers


def _start_input_reader(loop, prompt):
    """Read stdin lines in a daemon thread so blocking input() cannot stall shutdown."""
    queue = asyncio.Queue()
    request_next = threading.Event()

    def reader():
        while True:
            request_next.wait()
            request_next.clear()
            try:
                item = input(prompt)
            except (EOFError, OSError):
                item = None
            try:
                loop.call_soon_threadsafe(queue.put_nowait, item)
            except RuntimeError:
                break
            if item is None:
                break

    threading.Thread(target=reader, name="cli-input-reader", daemon=True).start()
    return queue, request_next


async def _wait_or_stop(awaitable, stop_event):
    """Await an operation until it finishes or stop_event is set."""
    task = asyncio.create_task(awaitable)
    stop_task = asyncio.create_task(stop_event.wait())
    done, pending = await asyncio.wait((task, stop_task), return_when=asyncio.FIRST_COMPLETED)
    for pending_task in pending:
        pending_task.cancel()
    await asyncio.gather(*pending, return_exceptions=True)
    if task in done:
        return True, task.result()
    return False, None


async def _handle_status(node):
    """Print local node, etcd watch, follower clock sync, and peer health status."""
    endpoint = node.watching_endpoint
    watch = f"watching via {endpoint}" if endpoint else "connecting"
    print(f"Node '{node.node_id}' | role={node.role} | etcd {watch} | key={node.etcd_key}")
    if node.role == "follower":
        if node.clock.last_sync_s is None:
            print(f"  Clock: waiting for a successful ping to {node.leader_id}")
        else:
            age = time.monotonic() - node.clock.last_sync_s
            stale = "" if node.clock.synced else " [stale]"
            print(
                f"  Clock: leader={node.leader_id} offset={node.clock.offset_s * 1000:+.1f} ms "
                f"RTT={node.clock.last_rtt_s * 1000:.1f} ms "
                f"estimated error=±{node.clock.error_bound_s * 1000:.1f} ms, "
                f"last synced {age:.1f}s ago{stale}"
            )
    for peer_id, health in (await node.check_peers()).items():
        print(f"  - {peer_id}: {health}")


async def _handle_play(node, track_path):
    """Publish a play command to etcd and print the result."""
    try:
        revision = await node.publish_play(track_path)
        print(f"Play published to etcd at revision {revision}.")
    except FileNotFoundError as exc:
        print(f"Play failed: {exc}")
        tracks = list_tracks(node.audio.tracks_dir)
        if tracks:
            shown = tracks[:5]
            header = (
                f"Available tracks (first {len(shown)} of {len(tracks)}):"
                if len(tracks) > 5 else "Available tracks:"
            )
            print(header)
            for name in shown:
                print(f"  - {name}")
    except Exception as exc:
        print(f"Play failed: {exc}")


async def _handle_stop(node):
    """Publish a stop command to etcd and print the result."""
    try:
        revision = await node.publish_stop()
        print(f"Stop published to etcd at revision {revision}.")
    except Exception as exc:
        print(f"Stop failed: {exc}")


async def run(node):
    commands = "Commands: play <track>, stop, status, quit"
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()
    registered_signals = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
            registered_signals.append(sig)
        except NotImplementedError:
            pass

    try:
        started, _ = await _wait_or_stop(node.start(), stop_event)
        if not started or stop_event.is_set():
            return
        print(commands, flush=True)
        input_queue, request_next = _start_input_reader(loop, f"[{node.node_id}]> ")
        while not stop_event.is_set():
            # Read user input without blocking the event loop
            request_next.set()
            got_line, line = await _wait_or_stop(input_queue.get(), stop_event)
            if not got_line:
                print()
                break
            if line is None:
                await stop_event.wait()  # In case of ctrl + D or uninteractive terminal, wait for a signal to exit gracefully
                break

            parts = line.strip().split(maxsplit=1)
            if not parts:
                continue
            cmd = parts[0].lower()

            if cmd in ("quit", "exit"):
                break
            if cmd == "status":
                await _handle_status(node)
            elif cmd == "play" and len(parts) >= 2:
                await _handle_play(node, parts[1])
            elif cmd == "stop" and len(parts) == 1:
                await _handle_stop(node)
            else:
                print(commands)
    finally:
        for sig in registered_signals:
            loop.remove_signal_handler(sig)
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
