"""CSV manager — per-symbol daily CSV output with buffered writes."""

from __future__ import annotations

import csv
import logging
import os
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from collector.config import CollectorConfig
from collector.models import Snapshot

logger = logging.getLogger(__name__)


class CsvManager:
    """Manages per-symbol CSV files with daily rotation and buffered writes.

    Directory structure:
      data/
        BTC/
          snapshots_2026-06-08.csv
          markets.csv
        ETH/
          ...
    """

    def __init__(self, config: CollectorConfig) -> None:
        self.config = config
        self.data_dir = Path(config.data_dir)
        self.buffer_size = config.csv.buffer_size
        self.buffer_seconds = config.csv.buffer_seconds
        self.daily_rotation = config.csv.daily_rotation

        # symbol -> list of dict rows (buffer)
        self._buffers: dict[str, list[dict]] = defaultdict(list)
        # symbol -> last flush time
        self._last_flush: dict[str, float] = {}
        # symbol -> current file handle
        self._files: dict[str, tuple[str, object]] = {}

        # Track which files we've written headers to
        self._headers_written: set[str] = set()

    def _get_filepath(self, symbol: str) -> Path:
        """Get the current CSV file path for a symbol."""
        symbol_dir = self.data_dir / symbol.upper()
        symbol_dir.mkdir(parents=True, exist_ok=True)

        if self.daily_rotation:
            date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            return symbol_dir / f"snapshots_{date_str}.csv"
        else:
            return symbol_dir / "snapshots.csv"

    def _ensure_header(self, filepath: str, symbol: str) -> None:
        """Write CSV header if file is new."""
        if filepath in self._headers_written:
            return

        path = Path(filepath)
        if not path.exists() or path.stat().st_size == 0:
            with open(path, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=Snapshot.CSV_COLUMNS)
                writer.writeheader()
            logger.debug("Created new CSV for %s: %s", symbol, path.name)

        self._headers_written.add(filepath)

    def write_snapshot(self, snapshot: Snapshot) -> None:
        """Buffer a snapshot for writing."""
        symbol = snapshot.symbol.upper()
        self._buffers[symbol].append(snapshot.to_csv_row())

        # Check if we should flush
        now = time.monotonic()
        last = self._last_flush.get(symbol, now)

        if (
            len(self._buffers[symbol]) >= self.buffer_size
            or (now - last) >= self.buffer_seconds
        ):
            self._flush_symbol(symbol)

    def _flush_symbol(self, symbol: str) -> None:
        """Flush buffered rows to CSV for a specific symbol."""
        rows = self._buffers.get(symbol, [])
        if not rows:
            return

        filepath = str(self._get_filepath(symbol))
        self._ensure_header(filepath, symbol)

        try:
            with open(filepath, "a", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=Snapshot.CSV_COLUMNS)
                writer.writerows(rows)
        except Exception as exc:
            logger.error("Failed to write CSV for %s: %s", symbol, exc)
            return

        count = len(rows)
        self._buffers[symbol].clear()
        self._last_flush[symbol] = time.monotonic()

        if count > 0:
            logger.debug(
                "Flushed %d rows to %s/%s",
                count, symbol, Path(filepath).name,
            )

    def flush_all(self) -> None:
        """Flush all buffered data to disk."""
        for symbol in list(self._buffers.keys()):
            self._flush_symbol(symbol)

    def write_markets_csv(
        self,
        symbol: str,
        settlements: list[dict],
    ) -> None:
        """Write/overwrite markets.csv for a symbol."""
        symbol_dir = self.data_dir / symbol.upper()
        symbol_dir.mkdir(parents=True, exist_ok=True)
        filepath = symbol_dir / "markets.csv"

        fieldnames = [
            "market_id", "symbol", "start_time", "end_time",
            "strike_price", "settlement_price", "market_result",
        ]

        existing = {}
        if filepath.exists():
            try:
                with open(filepath, "r", encoding="utf-8") as f:
                    reader = csv.DictReader(f)
                    for row in reader:
                        existing[row.get("market_id", "")] = row
            except Exception:
                pass

        # Merge new settlements into existing
        for s in settlements:
            existing[s.get("market_id", "")] = s

        with open(filepath, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for row in existing.values():
                writer.writerow(row)

    def get_file_count(self) -> dict[str, int]:
        """Get snapshot count per symbol (for monitoring)."""
        counts = {}
        for symbol_dir in sorted(self.data_dir.iterdir()):
            if symbol_dir.is_dir():
                symbol = symbol_dir.name
                total = 0
                for csv_file in symbol_dir.glob("snapshots_*.csv"):
                    try:
                        with open(csv_file, "r") as f:
                            # Count lines minus header
                            total += sum(1 for _ in f) - 1
                    except Exception:
                        pass
                if total > 0:
                    counts[symbol] = total
        return counts
