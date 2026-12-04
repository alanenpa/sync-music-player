import asyncio
import io
import logging
import time
from pathlib import Path

import pygame


class AudioPlayer:
    def __init__(self, no_audio=False, output_latency_s=0.0):
        self._no_audio = no_audio           # --no-audio flag disables audio playback
        self._mixer_initialized = False
        self._pending_task = None
        self._playback_lock = asyncio.Lock()
        self._output_latency_s = output_latency_s

    def setup_audio(self):
        """Tries to initialize mixer if audio is enabled and not already initialized."""
        if self._no_audio or self._mixer_initialized:
            return
        try:
            pygame.mixer.init(frequency=44100, size=-16, channels=2, buffer=512)
            self._mixer_initialized = True
            logging.info(f"Initialized pygame.mixer: {pygame.mixer.get_init()}")
        except pygame.error as exc:
            logging.error(f"Failed to initialize pygame.mixer; continuing without audio: {exc}")

    async def _cancel_scheduled_play(self):
        """Helper function to cancel and await any pending scheduled playback task."""
        if self._pending_task is not None and not self._pending_task.done():
            self._pending_task.cancel()
            await asyncio.gather(self._pending_task, return_exceptions=True)
        self._pending_task = None

    async def schedule_play(self, track_path, local_deadline):
        """Schedule an absolute start time on this player's monotonic clock."""
        resolved = Path(track_path)
        if not resolved.is_file():
            raise FileNotFoundError(f"Audio file not found: '{track_path}'")
        # Submit audio early enough to account for the configured device latency.
        deadline = local_deadline - self._output_latency_s
        async with self._playback_lock:
            await self._cancel_scheduled_play()
            logging.info(
                f"Scheduled playback: track={track_path} "
                f"in_ms={(deadline - time.monotonic()) * 1000:.1f} "
                f"output_latency_ms={self._output_latency_s * 1000:.1f}"
            )
            self._pending_task = asyncio.create_task(self._play_at(str(resolved), deadline))

    async def stop_playback(self):
        async with self._playback_lock:
            await self._cancel_scheduled_play()
            if self._mixer_initialized:
                pygame.mixer.music.stop()
            logging.info("Playback stopped")

    async def _play_at(self, track_path, deadline):
        try:
            data = None
            if self._mixer_initialized:
                data = await asyncio.to_thread(Path(track_path).read_bytes)

            remaining = deadline - time.monotonic()
            if remaining > 0:
                await asyncio.sleep(remaining)

            if self._mixer_initialized:
                pygame.mixer.music.load(io.BytesIO(data), Path(track_path).name)
                late_s = max(time.monotonic() - deadline, 0.0)
                if late_s > 0.02:
                    pygame.mixer.music.play(start=late_s)
                else:
                    pygame.mixer.music.play()
            else:
                late_s = max(time.monotonic() - deadline, 0.0)
            logging.info(f"Playback started: track={track_path} late_ms={late_s*1000:.1f}")
        except asyncio.CancelledError:
            logging.info(f"Scheduled playback cancelled: track={track_path}")
            raise
        except (pygame.error, OSError) as exc:
            logging.error(f"Audio playback failed: track={track_path} error={exc}")

    async def close_audio(self):
        async with self._playback_lock:
            await self._cancel_scheduled_play()
            if self._mixer_initialized:
                try:
                    pygame.mixer.music.stop()
                    pygame.mixer.quit()
                except pygame.error as exc:
                    logging.error(f"Error closing pygame.mixer: {exc}")
                finally:
                    self._mixer_initialized = False
