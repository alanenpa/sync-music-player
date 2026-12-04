<p align="center">
  <img src="logo.svg" alt="Sync Music Player" width="120">
</p>

# Sync Music Player

Distributed synchronized music player built with Python, `grpcio`, and `pygame`. Players share playback state through etcd's gRPC API and use direct gRPC connections for clock synchronization and peer health checks.

## Setup

1. Update the virtual environment:
```bash
uv sync
```

2. Install [`etcd`](https://etcd.io/docs/v3.5/install/#installation-via-os-packages) separately before running. 
3. Ensure the same audio files are available in `tracks/` on every node (for example `tracks/blinkmoth.mp3` and `tracks/verclub.mp3`).


## Project Structure

```text
proto/                 # etcd playback and direct peer RPC definitions
scripts/
└── generate_proto.py  # Compiles protobufs into src/sync_music_player/rpc/generated/
tracks/                # Local audio files played by name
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

### Local

1. Start `etcd` in its own terminal (default client endpoint `127.0.0.1:2379`):
   ```bash
   etcd
   ```
2. Start the leader from the project directory:
   ```bash
   uv run sync-music-player --id node-1 --role leader --listen 127.0.0.1:6000 --peers node-2=127.0.0.1:6001 --etcd-endpoints 127.0.0.1:2379
   ```
3. Start a follower in another terminal (add `--no-audio` if testing on one machine):
   ```bash
   uv run sync-music-player --id node-2 --role follower --leader-id node-1 --listen 127.0.0.1:6001 --peers node-1=127.0.0.1:6000 --etcd-endpoints 127.0.0.1:2379
   ```

### Distributed

Example across two machines on the same network (`Machine A: 192.168.1.10` and `Machine B: 192.168.1.20`):

1. Find each machine's IP address (e.g. `hostname -I`) 
    - and allow `2379/tcp` (`etcd`) and the player `--listen` ports (`6000/tcp`, `6001/tcp`) through the firewall.
2. Start `etcd` on Machine A listening on all interfaces:
   ```bash
   etcd --listen-client-urls http://0.0.0.0:2379 --advertise-client-urls http://192.168.1.10:2379
   ```
3. Start the leader on Machine A:
   ```bash
   uv run sync-music-player --id node-1 --role leader --listen 0.0.0.0:6000 --peers node-2=192.168.1.20:6001 --etcd-endpoints 192.168.1.10:2379
   ```
4. Start the follower on Machine B:
   ```bash
   uv run sync-music-player --id node-2 --role follower --leader-id node-1 --listen 0.0.0.0:6001 --peers node-1=192.168.1.10:6000 --etcd-endpoints 192.168.1.10:2379
   ```

Players without a `--role` flag default to follower. Each follower needs `--leader-id` matching the leader's entry in `--peers`. Followers sample the leader's monotonic clock at startup, every 30 seconds (`--sync-interval`), and on demand if a `play` command arrives before a fresh sync. Use `--lead-time` to change the leader's five-second margin, `--audio-latency-ms` for output device latency, `--no-audio` to disable `pygame.mixer`, and `--etcd-key` to isolate playback groups (default `/sync-player/playback/current`). Multiple addresses after `--etcd-endpoints` should point to members of the same etcd cluster. Clock sync estimates an offset without changing the system clock; etcd and peer connections use plaintext gRPC on a trusted network.

### Interactive Commands

- `play <track>` — Publish a track from `tracks/` from the leader with a five-second lead time (by filename or name without extension, e.g. `play blinkmoth` or `play verclub.mp3`).
- `stop` — Stop current or scheduled playback across the group from the leader.
- `tracks` — List available audio files in `tracks/`.
- `status` — Show the local role, etcd watch connection, and the follower's clock offset, estimated error, round-trip time, and time since the last sync. Query configured peers for their watch status and response time.
- `quit` / `exit` — Shut down the node gracefully (also handled on `Ctrl+C` and `SIGTERM`).

The latest published command takes precedence, and a newly scheduled track lets active playback continue until the new start time. A live update that arrives late can seek ahead in the track. Reconnecting players skip expired start times from their initial read. Monotonic timestamps belong to the leader host's current boot, so clear the previous playback by issuing `stop` if that host reboots before starting a new track. Logs are written to `logs/<node_id>.log`.

## Regenerating gRPC Stubs

If a file under `proto/` changes, regenerate the stubs with:

```bash
uv run python scripts/generate_proto.py
```
