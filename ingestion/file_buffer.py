"""Local file buffer for event durability.

Events are written to local disk BEFORE being pushed to Kafka.
This ensures that if the process crashes after receiving an event
but before Kafka acknowledgment, the event can be recovered from
the write-ahead log (WAL).

Architecture note from the whiteboard: "writer to local file" ->
"push vs grab from each host" -> "push kafka Queue"
"""

import json
import os
import threading
import time
from pathlib import Path
from typing import Optional


class FileBuffer:
    def __init__(self, buffer_dir: str = "/tmp/ad_event_buffer"):
        self.buffer_dir = Path(buffer_dir)
        self.buffer_dir.mkdir(parents=True, exist_ok=True)
        self.current_file: Optional[object] = None
        self.current_file_path: Optional[Path] = None
        self.lock = threading.Lock()
        self.events_in_current_file = 0
        self.max_events_per_file = 10_000
        self.total_buffered = 0
        self.total_flushed = 0
        self._rotate_file()

    def _rotate_file(self):
        """Rotate to a new buffer file. Old files are kept for recovery."""
        if self.current_file:
            self.current_file.close()
        timestamp = int(time.time() * 1000)
        self.current_file_path = self.buffer_dir / f"events_{timestamp}.jsonl"
        self.current_file = open(self.current_file_path, "a")
        self.events_in_current_file = 0

    def write(self, event_json: str) -> bool:
        """Write event to local buffer file (WAL). Returns True on success."""
        with self.lock:
            try:
                self.current_file.write(event_json + "\n")
                self.current_file.flush()
                os.fsync(self.current_file.fileno())
                self.events_in_current_file += 1
                self.total_buffered += 1

                if self.events_in_current_file >= self.max_events_per_file:
                    self._rotate_file()
                return True
            except OSError:
                return False

    def read_unprocessed(self) -> list[str]:
        """Read all events from unprocessed buffer files (for crash recovery)."""
        events = []
        for filepath in sorted(self.buffer_dir.glob("events_*.jsonl")):
            if filepath == self.current_file_path:
                continue  # Skip the active file
            with open(filepath) as f:
                for line in f:
                    line = line.strip()
                    if line:
                        events.append(line)
        return events

    def mark_processed(self, filepath: str):
        """Mark a buffer file as fully processed (safe to delete)."""
        processed_path = Path(filepath).with_suffix(".processed")
        Path(filepath).rename(processed_path)
        self.total_flushed += 1

    def cleanup_processed(self, max_age_hours: int = 24):
        """Remove processed files older than max_age_hours."""
        cutoff = time.time() - (max_age_hours * 3600)
        for filepath in self.buffer_dir.glob("events_*.processed"):
            if filepath.stat().st_mtime < cutoff:
                filepath.unlink()

    def close(self):
        with self.lock:
            if self.current_file:
                self.current_file.close()
