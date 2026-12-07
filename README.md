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
2. Start the preferred leader from the project directory:
   ```bash
   uv run sync-music-player --id node-1 --role leader --listen 127.0.0.1:6000 --peers node-1=127.0.0.1:6000 node-2=127.0.0.1:6001 --etcd-endpoints 127.0.0.1:2379
   ```
3. Start a follower in another terminal (add `--no-audio` if testing on one machine):
   ```bash
   uv run sync-music-player --id node-2 --listen 127.0.0.1:6001 --peers node-1=127.0.0.1:6000 node-2=127.0.0.1:6001 --etcd-endpoints 127.0.0.1:2379
   ```

### Distributed (3-node cluster with automatic failover)

Example across three machines (`192.168.1.10`, `192.168.1.20`, `192.168.1.30`):

1. Allow `2379/tcp` (etcd clients), `2380/tcp` (etcd peer Raft), and the player `--listen` port (e.g. `6000/tcp`) through each machine's firewall.
2. Start one `etcd` cluster member on each machine:
   - Machine A (`192.168.1.10`):
     ```bash
     etcd --name etcd-1 --data-dir etcd-1.etcd \
       --listen-client-urls http://0.0.0.0:2379 --advertise-client-urls http://192.168.1.10:2379 \
       --listen-peer-urls http://0.0.0.0:2380 --initial-advertise-peer-urls http://192.168.1.10:2380 \
       --initial-cluster etcd-1=http://192.168.1.10:2380,etcd-2=http://192.168.1.20:2380,etcd-3=http://192.168.1.30:2380 \
       --initial-cluster-state new
     ```
   - Machines B (`192.168.1.20`) and C (`192.168.1.30`): run the same command with `--name etcd-2` / `etcd-3` and the machine's own IP in `--advertise-client-urls` and `--initial-advertise-peer-urls`.
3. Start the players (each lists all peers and all three etcd endpoints):
   - Machine A (preferred initial leader):
     ```bash
     uv run sync-music-player --id node-1 --role leader --listen 0.0.0.0:6000 --advertise 192.168.1.10:6000 \
       --peers node-1=192.168.1.10:6000 node-2=192.168.1.20:6000 node-3=192.168.1.30:6000 \
       --etcd-endpoints 192.168.1.10:2379 192.168.1.20:2379 192.168.1.30:2379
     ```
   - Machine B (`node-2`) and Machine C (`node-3`): omit `--role leader` (default `follower`), set `--id` and `--advertise` to that machine's ID and IP, and pass the same `--peers` and `--etcd-endpoints`.

Nodes elect a single leader via an etcd lease (`--role leader` skips the 1.5 s startup wait so it wins initial election without stealing leadership from an already running cluster). Only the active leader can write lease-fenced playback commands. If the leader exits cleanly, it revokes its lease for fast handover; if a node or its machine crashes, surviving nodes elect a new leader once the 5 s lease TTL expires (as long as etcd quorum remains, e.g. 2 of 3 members) and immediately re-sync follower clocks. Use `--advertise HOST:PORT` whenever `--listen` is a wildcard address (`0.0.0.0:PORT`) unless this node is included in `--peers` (which also supplies `status` health targets; followers discover the active leader's address directly from etcd). Use `--lead-time` to adjust the five-second margin, `--audio-latency-ms` for output device latency, `--no-audio` to disable `pygame.mixer`, and `--etcd-key` to isolate playback groups (default `/sync-player/playback/current`). Clock sync estimates an offset without changing the system clock; etcd and peer connections use plaintext gRPC on a trusted network.

### Interactive Commands

- `play <track>` — Publish a track from `tracks/` from the leader with a five-second lead time (by filename or name without extension, e.g. `play blinkmoth` or `play verclub.mp3`).
- `stop` — Stop current or scheduled playback across the group from the leader.
- `tracks` — List available audio files in `tracks/`.
- `status` — Show the local role, active leader, etcd watch connection, and the follower's clock offset, estimated error, round-trip time, and time since the last sync. Query configured peers for their watch status and response time.
- `quit` / `exit` — Shut down the node gracefully (revoking the leader lease if held; also handled on `Ctrl+C` and `SIGTERM`).

The latest published command takes precedence, and a newly scheduled track lets active playback continue until the new start time. A live update that arrives late can seek ahead in the track. Reconnecting players skip expired start times from their initial read. Monotonic timestamps belong to the leader host's current boot, so clear the previous playback by issuing `stop` if that host reboots before starting a new track. Logs are written to `logs/<node_id>.log`.

## Regenerating gRPC Stubs

If a file under `proto/` changes, regenerate the stubs with:

```bash
uv run python scripts/generate_proto.py
```
