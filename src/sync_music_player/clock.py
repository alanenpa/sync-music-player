import asyncio
import logging
import time
from collections import deque

from sync_music_player.config import (
    CLOCK_DRIFT_PPM,
    CLOCK_MAX_AGE_MARGIN_S,
    CLOCK_OFFSET_JUMP_S,
    CLOCK_PING_GAP_S,
    CLOCK_SAMPLES_PER_ROUND,
    CLOCK_WINDOW_ROUNDS,
    DEFAULT_SYNC_INTERVAL,
)


class ClockSync:
    """Estimate the leader's monotonic clock offset from low-RTT ping samples."""

    def __init__(
        self, is_reference=False, samples_per_round=CLOCK_SAMPLES_PER_ROUND, window_rounds=CLOCK_WINDOW_ROUNDS,
        sync_interval=DEFAULT_SYNC_INTERVAL, max_age_s=None,
    ):
        self.offset_s = 0.0
        self.last_rtt_s = None
        self.last_sync_s = None
        self._is_reference = is_reference  # leader's own clock is a reference clock
        self._sample_time_s = None
        self._samples_per_round = samples_per_round
        self._max_age_s = max_age_s if max_age_s is not None else window_rounds * sync_interval + CLOCK_MAX_AGE_MARGIN_S
        self._window = deque(maxlen=window_rounds)   # (local_time, rtt, offset)

    @property
    def synced(self):
        if self._is_reference:
            return True
        if self.last_sync_s is None:
            return False
        return (time.monotonic() - self.last_sync_s) <= self._max_age_s

    @property
    def error_bound_s(self):
        """Offset's estimated worst error (~rtt/2 plus accumulated clock drift)."""
        if self.last_rtt_s is None or self._sample_time_s is None:
            return None
        return self.last_rtt_s / 2.0 + CLOCK_DRIFT_PPM * max(time.monotonic() - self._sample_time_s, 0.0)

    async def sync(self, client, peer_id, peer_addr, sender_id):
        best = None
        failures = 0
        for _ in range(self._samples_per_round):
            try:
                t0, t1, t2, t3 = await client.ping(peer_id, peer_addr, sender_id)
            except Exception as exc:
                failures += 1
                logging.warning(f"Ping failed: {exc}")
                if failures >= (2 if best is None else 3):
                    break
                continue
            rtt = max((t3 - t0) - (t2 - t1), 0.0)       # time spent online
            offset = ((t1 - t0) + (t2 - t3)) / 2.0      # leader - own
            if best is None or rtt < best[1]:
                best = (t3, rtt, offset)                # the smallest RTT of the round
            await asyncio.sleep(CLOCK_PING_GAP_S)

        if best is None:
            return

        # A large offset jump can indicate that the leader host rebooted.
        if self._window and abs(best[2] - self.offset_s) > CLOCK_OFFSET_JUMP_S:
            logging.warning(f"Offset jumped over {CLOCK_OFFSET_JUMP_S:g} s, discarding old samples")
            self._window.clear()
        self._window.append(best)

        # Select the sample with the smallest estimated error, including drift.
        now = time.monotonic()

        def score(sample):
            t, rtt, _ = sample
            return rtt / 2.0 + CLOCK_DRIFT_PPM * (now - t)
        fresh = [s for s in self._window if now - s[0] <= self._max_age_s] or [best]
        sample = min(fresh, key=score)
        sample_time, rtt, offset = sample

        self.offset_s = offset
        self.last_rtt_s = rtt
        self._sample_time_s = sample_time
        self.last_sync_s = now
        logging.info(
            f"Clock sync: peer={peer_id} offset_ms={offset*1000:.2f} rtt_ms={rtt*1000:.2f} "
            f"round_best_rtt_ms={best[1]*1000:.2f} window={len(fresh)}"
        )

    def leader_now(self):
        return time.monotonic() + self.offset_s

    def to_local(self, leader_s):
        """Leader's monotonic time --> own monotonic time"""
        return leader_s - self.offset_s
