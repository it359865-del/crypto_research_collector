"""Jump detector — detects abnormal 1-second price changes."""

from __future__ import annotations

import logging
from typing import Optional

from collector.config import CollectorConfig

logger = logging.getLogger(__name__)


class JumpDetector:
    """Detects price jumps > threshold in a 1-second interval.

    A jump is defined as: |price_t - price_{t-1}| / price_{t-1} > threshold_pct
    """

    def __init__(self, config: CollectorConfig) -> None:
        self.threshold_pct: float = config.jump.threshold_pct
        self._last_price: dict[str, float] = {}

    def detect(
        self, symbol: str, current_price: Optional[float]
    ) -> tuple[bool, Optional[float], Optional[str]]:
        """Detect if a jump occurred.

        Args:
            symbol: Coin symbol.
            current_price: Latest exchange price.

        Returns:
            Tuple of (jump_indicator, jump_size, jump_direction).
            jump_direction is "UP", "DOWN", or None.
        """
        if current_price is None or current_price <= 0:
            return False, None, None

        last = self._last_price.get(symbol)
        self._last_price[symbol] = current_price

        if last is None or last <= 0:
            return False, None, None

        change_pct = (current_price - last) / last * 100.0

        if abs(change_pct) >= self.threshold_pct:
            direction = "UP" if change_pct > 0 else "DOWN"
            logger.debug(
                "Jump detected: %s | %.4f%% | %s",
                symbol, change_pct, direction,
            )
            return True, abs(change_pct), direction

        return False, None, None

    def reset(self, symbol: Optional[str] = None) -> None:
        """Reset state for a symbol or all symbols."""
        if symbol:
            self._last_price.pop(symbol, None)
        else:
            self._last_price.clear()
