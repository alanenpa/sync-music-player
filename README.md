<p align="center">
  <img src="logo.svg" alt="Sync Music Player" width="120">
</p>

# Sync Music Player

Each node runs a player and an etcd member. etcd replicates playback commands with Raft, and the players elect a playback leader automatically.

## How etcd is used

- **Shared playback state.** `play` and `stop` update `/sync-player/playback/current`. Every player watches that key and applies the latest instruction locally.
- **Raft consensus.** The etcd members agree on the order of writes. With three members, two are enough to commit a write. A commit confirms that the instruction was stored, while each player handles its own audio output.
- **Playback leader fault tolerance.** Players elect a playback leader using an [etcd lease](https://etcd.io/docs/v3.7/learning/api/#lease-api). Every playback write checks that the publisher still owns leadership. If the leader goes offline, another player takes over and followers sync their clocks to it. The playback leader and etcd's internal Raft leader are elected separately.

## Setup

Install [etcd and etcdctl](https://etcd.io/docs/v3.7/install/), then run `uv sync` in the project directory. Make sure the same files are available in `tracks/` on each machine.

## Run locally

For local testing, use the default settings in `cluster.toml`. From the project directory, run one command per terminal, starting with `node-1`. The launcher starts etcd for you. Add `--no-audio` for a silent test. Player options (`--audio-latency-ms`, `--lead-time`, `--sync-interval`, and `--etcd-key`) can also be passed to `scripts/run_node.py`.

```bash
# Terminal 1
uv run python scripts/run_node.py --id node-1

# Terminal 2
uv run python scripts/run_node.py --id node-2 \
  --client-port 22379 --peer-port 22380 --player-port 6001

# Terminal 3
uv run python scripts/run_node.py --id node-3 \
  --client-port 32379 --peer-port 32380 --player-port 6002
```

Type `status` to find the playback leader. On that node, type `play blinkmoth.mp3` or `stop`. Use `tracks` to list filenames.

## Run on separate machines

1. Copy the same `cluster.toml` (`seed_id`, `seed_endpoint`, `cluster_token`) to every machine, and set `seed_endpoint` to the initial node's LAN IP address and etcd port, for example `192.168.1.10:2379`.
2. Each node uses three TCP ports. Allow them between the machines on a trusted network:
   - `2379` for etcd client traffic, including joins and playback updates.
   - `2380` for Raft elections and replication between etcd members.
   - `6000` for direct player gRPC calls, including clock sync and health checks.
3. Start the initial node first. On each machine, run `uv run python scripts/run_node.py --id node-1`, replacing `node-1` with a unique `--id` for that machine (add `--host HOST` to override the advertised IP if a host has multiple interfaces or a VPN).

New nodes join automatically as learners (non-voting members) and become voters once they catch up with the Raft log. If the seed (the initial node) is offline, a new machine can use `--join HOST:PORT` to contact another voter.

## Restart or start fresh

`quit` or `exit` stops both the player and its etcd process. Restart with the same ID, ports, and data directory to rejoin as the same voter. When restarting a saved multi-node cluster, start at least a quorum of voters (for example, two of the three terminals) instead of waiting for the first node's prompt; waiting for the seed's prompt applies only when bootstrapping with `--fresh`.

For a fresh local demo, stop the old launchers and run the seed with `--fresh`:

```bash
uv run python scripts/run_node.py --id node-1 --fresh
```

Wait for its prompt, then use the normal terminal 2 and 3 commands. They pick up the new data root automatically in the same project checkout. Later restarts use it too. Pass `--data-root PATH` if you want to open a different saved demo explicitly.

The previous demo's etcd files (playback state, Raft log, and membership) stay in their original directory. If a port is occupied, stop the old process using it or choose a free port. Check `logs/etcd-<node-id>.log` and `logs/<node-id>.log` if startup or playback stalls.

## Try failover

1. With three nodes running, type `status` and start `play blinkmoth.mp3` on the playback leader.
2. Quit that node. The remaining two retain quorum. Use `status` to find the new playback leader and try `stop` there.
3. Quit one more node. New writes can't commit until a second voter returns. Restart a stopped node with its saved data.

To inspect the local **Raft leader** separately:

```bash
etcdctl --endpoints=127.0.0.1:2379,127.0.0.1:22379,127.0.0.1:32379 \
  endpoint status --write-out=table
```

After editing a protobuf, regenerate the bindings with `uv run python scripts/generate_proto.py`.
