# Sync Music Player

Distributed synchronized music player built with Python, `grpcio`, and `pygame`. Players share playback state through etcd's gRPC API and use direct gRPC connections for peer health checks.

## Setup

```bash
uv sync
```

Ensure the same audio file is available on every node (for example `blinkmoth.mp3`).
Install etcd separately and make sure the `etcd` command is available on your `PATH`.

## Project Structure

```text
proto/                 # etcd playback and direct peer health definitions
scripts/
└── generate_proto.py  # Compiles protobufs into src/sync_music_player/rpc/generated/
src/sync_music_player/
├── cli.py             # CLI flags and interactive command loop
├── node.py            # MusicSyncNode orchestrator
├── etcd_playback.py   # Publish and watch shared playback state
├── audio.py           # Scheduled playback via pygame.mixer
└── rpc/
    ├── client.py      # Direct peer health requests
    ├── server.py      # Direct peer health endpoint
    └── generated/     # Generated protobuf/gRPC modules
```

## Usage

For a local demo, start etcd in a third terminal and leave it running while you test:

```bash
# Terminal 3 (etcd)
etcd
```

Its default client endpoint is `127.0.0.1:2379`. Start both players from the project directory in terminals 1 and 2:

```bash
# Terminal 1
uv run sync-music-player --id node-1 --listen 127.0.0.1:6000 --peers node-2=127.0.0.1:6001 --etcd-endpoints 127.0.0.1:2379

# Terminal 2
uv run sync-music-player --id node-2 --listen 127.0.0.1:6001 --peers node-1=127.0.0.1:6000 --etcd-endpoints 127.0.0.1:2379
```

Add `--no-audio` to run without initializing `pygame.mixer`.

Use the same `--etcd-key` across a playback group (default `/sync-player/playback/current`). Multiple addresses after `--etcd-endpoints` should point to members of the same etcd cluster. Players on different hosts need synchronized system clocks and matching audio paths. The etcd and peer connections use plaintext gRPC on a trusted network.

### Interactive Commands

- `play <track_path>` — Publish a track from any player with a five-second lead time.
  - `play blinkmoth.mp3` for the default test file.
- `stop` — Stop current or scheduled playback across the group.
- `status` — Show the local etcd watch connection and query configured peers directly for their watch status and response time.
- `quit` / `exit` — Shut down the node gracefully.

The latest published command takes precedence. Reconnecting players read the latest value and skip expired starts. Logs are written to `logs/<node_id>.log`.

## Regenerating gRPC Stubs

If a file under `proto/` changes, regenerate the stubs with:

```bash
uv run python scripts/generate_proto.py
```
