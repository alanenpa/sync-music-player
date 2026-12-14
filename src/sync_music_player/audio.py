import asyncio
import io
import logging
import time
from pathlib import Path

import pygame

from sync_music_player.config import (
    AUDIO_BUFFER,
    AUDIO_CHANNELS,
    AUDIO_FREQUENCY,
    AUDIO_SEEK_THRESHOLD_S,
    AUDIO_SIZE,
    DEFAULT_TRACKS_DIR,
)


def validate_name(value, error_msg):
    """Validate and normalize a bare name without directory traversal."""
    if not isinstance(value, str):
        raise ValueError(error_msg)
    name = value.strip()
    if not name or "\0" in name or "/" in name or "\\" in name or name in (".", ".."):
        raise ValueError(error_msg)
    return name


def validate_track_name(track_name):
    """Validate and normalize a bare track name without directory traversal."""
    return validate_name(track_name, f"Invalid track name: '{track_name}'")


def resolve_track(track_name, tracks_dir=DEFAULT_TRACKS_DIR):
    """Resolve a track by its complete filename inside tracks_dir."""
    name = validate_track_name(track_name)
    if not Path(name).suffix:
        raise FileNotFoundError(f"Use the full filename including the extension, e.g. '{name}.mp3'.")
    base = Path(tracks_dir)
    exact = base / name
    if exact.is_file():
        return exact
    raise FileNotFoundError(f"Audio file not found in '{base}': '{track_name}'")


def list_tracks(tracks_dir=DEFAULT_TRACKS_DIR):
    """Return sorted filenames of non-hidden regular files in tracks_dir."""
    base = Path(tracks_dir)
    if not base.is_dir():
        return []
    return sorted(
        path.name for path in base.iterdir()
        if path.is_file() and not path.name.startswith(".")
    )


class AudioPlayer:
    def __init__(self, no_audio=False, output_latency_s=0.0, tracks_dir=DEFAULT_TRACKS_DIR):
        self._no_audio = no_audio           # --no-audio flag disables audio playback
        self._mixer_initialized = False
        self._pending_task = None
        self._playback_lock = asyncio.Lock()
        self._output_latency_s = output_latency_s
        self.tracks_dir = Path(tracks_dir)

    def setup_audio(self):
        """Tries to initialize mixer if audio is enabled and not already initialized."""
        if self._no_audio or self._mixer_initialized:
            return
        try:
            pygame.mixer.init(frequency=AUDIO_FREQUENCY, size=AUDIO_SIZE, channels=AUDIO_CHANNELS, buffer=AUDIO_BUFFER)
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

    async def schedule_play(self, track_name, local_deadline):
        """Schedule an absolute start time on this player's monotonic clock."""
        resolved = resolve_track(track_name, self.tracks_dir)
        # Submit audio early enough to account for the configured device latency.
        deadline = local_deadline - self._output_latency_s
        async with self._playback_lock:
            await self._cancel_scheduled_play()
            logging.info(
                f"Scheduled playback: track={resolved.name} "
                f"in_ms={(deadline - time.monotonic()) * 1000:.1f} "
                f"output_latency_ms={self._output_latency_s * 1000:.1f}"
            )
            self._pending_task = asyncio.create_task(self._play_at(resolved, deadline))

    async def stop_playback(self):
        async with self._playback_lock:
            await self._cancel_scheduled_play()
            if self._mixer_initialized:
                pygame.mixer.music.stop()
            logging.info("Playback stopped")

    async def cancel_pending_play(self):
        async with self._playback_lock:
            await self._cancel_scheduled_play()

    async def _play_at(self, track_path, deadline):
        try:
            data = None
            if self._mixer_initialized:
                data = await asyncio.to_thread(track_path.read_bytes)

            remaining = deadline - time.monotonic()
            if remaining > 0:
                await asyncio.sleep(remaining)
            late_s = max(time.monotonic() - deadline, 0.0)

            if self._mixer_initialized:
                pygame.mixer.music.load(io.BytesIO(data), track_path.name)
                if late_s > AUDIO_SEEK_THRESHOLD_S:
                    pygame.mixer.music.play(start=late_s)
                else:
                    pygame.mixer.music.play()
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
