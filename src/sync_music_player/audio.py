import asyncio
import logging
import time
from pathlib import Path

import pygame

SPIN_S = 0.005   # last 5 ms are waited with busy-wait


class AudioPlayer:
    def __init__(self, no_audio=False, output_latency_s=0.0):
        self._no_audio = no_audio           # --no-audio flag disables audio playback
        self._mixer_initialized = False  
        self._pending_task = None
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
            try:
                await self._pending_task
            except asyncio.CancelledError:
                pass
        self._pending_task = None

    async def schedule_play(self, track_path, local_deadline):
        """local_deadline = local time.monotonic() moment when the sound must start"""
        resolved = Path(track_path)
        if not resolved.is_file():
            raise FileNotFoundError(f"Audio file not found: '{track_path}'")
        await self._cancel_scheduled_play()
        # play() has to be called by latency before so that the sound can be heard at the right moment
        deadline = local_deadline - self._output_latency_s
        logging.info(
            f"Scheduled playback: track={track_path} in_ms={(deadline - time.monotonic())*1000:.1f} "
            f"output_latency_ms={self._output_latency_s*1000:.1f}"
        )
        self._pending_task = asyncio.create_task(self._play_at(str(resolved), deadline))


    async def _play_at(self, track_path, deadline):
        try:
            if self._mixer_initialized:
                pygame.mixer.music.load(track_path)      # loading before waiting

            remaining = deadline - time.monotonic()
            if remaining > SPIN_S:
                await asyncio.sleep(remaining - SPIN_S)  # rough expectation (event loop available)
            while time.monotonic() < deadline:           # accurate expectation
                pass

            late_s = max(time.monotonic() - deadline, 0.0)
            if self._mixer_initialized:
                if late_s > 0.02:
                    pygame.mixer.music.play(start=late_s)    # too late, let's jump ahead
                else:
                    pygame.mixer.music.play()
            logging.info(f"Playback started: track={track_path} late_ms={late_s*1000:.1f}")
        except asyncio.CancelledError:
            logging.info(f"Scheduled playback cancelled: track={track_path}")
            raise
        except pygame.error as exc:
            logging.error(f"Audio playback failed: track={track_path} error={exc}")

    async def close_audio(self):
        await self._cancel_scheduled_play()
        if self._mixer_initialized:
            try:
                pygame.mixer.music.stop()
                pygame.mixer.quit()
            except pygame.error as exc:
                logging.error(f"Error closing pygame.mixer: {exc}")
            finally:
                self._mixer_initialized = False
