# Sync Music Player

Distributed synchronized music player built with Python, `grpcio`, and `pygame`. Players share playback state through etcd's gRPC API and use direct gRPC connections for clock synchronization and peer health checks.

## Setup

```bash
uv sync
```

Ensure the same audio file is available on every node (for example `blinkmoth.mp3`).

## Project Structure

```text
proto/                 # etcd playback and direct peer RPC definitions
scripts/
└── generate_proto.py  # Compiles protobufs into src/sync_music_player/rpc/generated/
src/sync_music_player/
├── cli.py             # CLI flags and interactive command loop
├── node.py            # MusicSyncNode orchestrator
├── etcd_playback.py   # Publish and watch shared playback state
├── clock.py           # Ping-based clock offset estimation
├── audio.py           # Scheduled playback via pygame.mixer
└── rpc/
    ├── client.py      # Direct peer ping and health requests
    ├── server.py      # Direct peer ping and health endpoints
    └── generated/     # Generated protobuf/gRPC modules
```

## Usage

Run `etcd` in a separate terminal for a local demo (install required). Its default client endpoint is `127.0.0.1:2379`. Start two players from the project directory:

```bash
# Terminal 1
uv run sync-music-player --id node-1 --role leader --listen 127.0.0.1:6000 --peers node-2=127.0.0.1:6001 --etcd-endpoints 127.0.0.1:2379

# Terminal 2
uv run sync-music-player --id node-2 --role follower --leader-id node-1 --listen 127.0.0.1:6001 --peers node-1=127.0.0.1:6000 --etcd-endpoints 127.0.0.1:2379
```

Players without a `--role` flag default to follower. Each follower needs `--leader-id` matching the leader's entry in `--peers`. Followers ping the leader at startup and every 30 seconds to refresh their playback offset. If a ping fails, the follower retries on the next cycle. Add `--no-audio` to run without initializing `pygame.mixer`.

Use the same `--etcd-key` across a playback group (default `/sync-player/playback/current`). Multiple addresses after `--etcd-endpoints` should point to members of the same etcd cluster. On separate machines, use reachable host addresses and matching audio paths. Clock sync estimates a playback offset without changing the system clock. The etcd and peer connections use plaintext gRPC on a trusted network.

### Interactive Commands

- `play <track_path>` — Publish a track from the leader with a five-second lead time.
  - `play blinkmoth.mp3` for the default test file.
- `stop` — Stop current or scheduled playback across the group from the leader.
- `status` — Show the local role, etcd watch connection, and the follower's clock offset, round-trip time, and sample age. Query configured peers for their watch status and response time.
- `quit` / `exit` — Shut down the node gracefully.

The latest published command takes precedence. Reconnecting players read the latest value and skip expired starts. Logs are written to `logs/<node_id>.log`.

## Regenerating gRPC Stubs

If a file under `proto/` changes, regenerate the stubs with:

```bash
uv run python scripts/generate_proto.py
```
