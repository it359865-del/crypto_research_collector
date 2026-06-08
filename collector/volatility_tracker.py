"""Rolling-window volatility and returns tracker per symbol."""

from __future__ import annotations

import logging
from collections import defaultdict, deque
from datetime import datetime, timezone

import numpy as np

from collector.config import CollectorConfig

logger = logging.getLogger(__name__)


class VolatilityTracker:
    """Tracks price history and computes rolling volatility metrics.

    Maintains a deque of (timestamp, price) per symbol.
    Computes volatility (std dev of log returns) and simple returns
    over configurable windows (30s, 60s, 300s).
    """

    def __init__(self, config: CollectorConfig) -> None:
        self.windows: list[int] = config.volatility.windows
        self.min_observations: int = config.volatility.min_observations
        # symbol -> deque of (timestamp: datetime, price: float)
        self._history: dict[str, deque[tuple[datetime, float]]] = defaultdict(
            lambda: deque(maxlen=max(self.windows) + 10)
        )
        # Maximum history we need to keep
        self._max_age_seconds: int = max(self.windows) + 5

    def add_price(
        self, symbol: str, price: float, timestamp: Optional[datetime] = None
    ) -> None:
        """Record a new price observation."""
        ts = timestamp or datetime.now(timezone.utc)
        self._history[symbol].append((ts, price))
        self._prune(symbol, ts)

    def _prune(self, symbol: str, now: datetime) -> None:
        """Remove observations older than max_age."""
        cutoff = now.timestamp() - self._max_age_seconds
        hist = self._history[symbol]
        while hist and hist[0][0].timestamp() < cutoff:
            hist.popleft()

    def get_returns(self, symbol: str, window_seconds: int) -> Optional[float]:
        """Calculate simple returns over the specified window.

        returns = (price_now - price_window_ago) / price_window_ago
        """
        hist = self._history.get(symbol)
        if not hist or len(hist) < 2:
            return None

        now = hist[-1][0]
        current_price = hist[-1][1]
        cutoff = now.timestamp() - window_seconds

        # Find the price closest to window_seconds ago
        best_price = None
        best_diff = float("inf")
        for ts, price in hist:
            diff = abs(ts.timestamp() - cutoff)
            if diff < best_diff:
                best_diff = diff
                best_price = price

        if best_price is None or best_price == 0:
            return None

        return (current_price - best_price) / best_price

    def get_volatility(self, symbol: str, window_seconds: int) -> Optional[float]:
        """Calculate annualized volatility over the specified window.

        Uses log returns standard deviation, annualized.
        vol = std(log_returns) * sqrt(seconds_per_year / window_seconds)
        """
        hist = self._history.get(symbol)
        if not hist or len(hist) < self.min_observations:
            return None

        now = hist[-1][0]
        cutoff = now.timestamp() - window_seconds

        # Collect prices within the window
        prices = [price for ts, price in hist if ts.timestamp() >= cutoff]

        if len(prices) < self.min_observations:
            return None

        prices_arr = np.array(prices, dtype=np.float64)
        if np.any(prices_arr <= 0):
            return None

        # Log returns
        log_returns = np.diff(np.log(prices_arr))

        if len(log_returns) < 2:
            return None

        # Standard deviation of log returns
        std = np.std(log_returns, ddof=1)

        # Annualize: multiply by sqrt(seconds_in_year / avg_interval_seconds)
        if len(prices_arr) >= 2:
            total_span = (hist[-1][0] - hist[0][0]).total_seconds()
            if total_span > 0:
                avg_interval = total_span / (len(prices_arr) - 1)
            else:
                avg_interval = 1.0
        else:
            avg_interval = 1.0

        seconds_per_year = 365 * 24 * 3600
        annualized_vol = std * np.sqrt(seconds_per_year / avg_interval)

        return float(annualized_vol)

    def get_sample_count(self, symbol: str, window_seconds: int) -> int:
        """Number of price observations used for the volatility calculation."""
        hist = self._history.get(symbol)
        if not hist:
            return 0
        now = hist[-1][0]
        cutoff = now.timestamp() - window_seconds
        return sum(1 for ts, _ in hist if ts.timestamp() >= cutoff)

    def get_all_metrics(
        self, symbol: str
    ) -> dict[str, Optional[float]]:
        """Get all volatility and returns metrics for a symbol."""
        metrics: dict[str, Optional[float]] = {}
        for window in self.windows:
            metrics[f"volatility_{window}s"] = self.get_volatility(symbol, window)
            metrics[f"returns_{window}s"] = self.get_returns(symbol, window)
            metrics[f"sample_count_{window}s"] = self.get_sample_count(symbol, window)
        return metrics
