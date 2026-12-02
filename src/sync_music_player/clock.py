import asyncio
import logging
import time
from collections import deque

DRIFT_PPM = 50e-6   # worst supposed clock crawling (50 ppm)


class ClockSync:
    """leader's time = time.monotonic() + offset_s (every machine uses its own monotonic-clock)"""
    """Every round eight samples are taken and then the sample with smallest RTT is used."""
    """If the error estimates of previous rounds' samples are smaller, then they can be used."""
    def __init__(self, is_reference=False, samples_per_round=8, window_rounds=8, max_age_s=40.0):
        self.offset_s = 0.0
        self.last_rtt_s = None
        self.error_bound_s = None          # offset's estimated worst mistake (~rtt/2)
        self.synced = is_reference         # leader's own clock is a reference clock
        self._samples_per_round = samples_per_round
        self._max_age_s = max_age_s
        self._window = deque(maxlen=window_rounds)   # (local_time, rtt, offset)

    async def sync(self, client, peer_id, peer_addr, sender_id):
        best = None
        failures = 0
        for _ in range(self._samples_per_round):
            try:
                t0, t1, t2, t3 = await client.ping(peer_id, peer_addr, sender_id)
            except Exception as exc:
                failures += 1
                logging.warning(f"Ping failed: {exc}")
                if failures >= 3:
                    break
                continue
            rtt = max((t3 - t0) - (t2 - t1), 0.0)       # time spent online
            offset = ((t1 - t0) + (t2 - t3)) / 2.0      # leader - own
            if best is None or rtt < best[1]:
                best = (t3, rtt, offset)                # the smallest RTT of the round
            await asyncio.sleep(0.02)

        if best is None:
            return None

        # Leader may have restarted (new monotonic zero) --> old samples are rubbish
        if self._window and abs(best[2] - self.offset_s) > 1.0:
            logging.warning("Offset jumped over 1 s, discarding old samples")
            self._window.clear()
        self._window.append(best)

        # Select the sample with the smallest estimated error: rtt/2 + crawl * age
        now = time.monotonic()
        def score(sample):
            t, rtt, _ = sample
            return rtt / 2.0 + DRIFT_PPM * (now - t)
        fresh = [s for s in self._window if now - s[0] <= self._max_age_s]
        _, rtt, offset = min(fresh, key=score)

        self.offset_s = offset
        self.last_rtt_s = rtt
        self.error_bound_s = rtt / 2.0
        self.synced = True
        logging.info(
            f"Clock sync: peer={peer_id} offset_ms={offset*1000:.2f} rtt_ms={rtt*1000:.2f} "
            f"round_best_rtt_ms={best[1]*1000:.2f} window={len(self._window)}"
        )
        return (offset, rtt)

    def leader_now(self):
        return time.monotonic() + self.offset_s

    def to_local(self, leader_s):
        """Leader's monotonic time --> own monotonic time"""
        return leader_s - self.offset_s

    def delay_until(self, leader_s):
        """Seconds to a moment (negative = late). For logging and status only."""
        return self.to_local(leader_s) - time.monotonic()