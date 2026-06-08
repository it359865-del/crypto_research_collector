"""Data models for the crypto research collector."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional


@dataclass
class MarketInfo:
    """Discovered Polymarket 5-minute market."""

    symbol: str
    market_id: str
    question: str
    condition_id: Optional[str] = None
    token_id_up: Optional[str] = None
    token_id_down: Optional[str] = None
    strike_price: Optional[float] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    event_slug: Optional[str] = None
    accepting_orders: bool = True

    @property
    def is_active(self) -> bool:
        """Market has started and not yet ended."""
        if self.start_time is None or self.end_time is None:
            return False
        tz = self.end_time.tzinfo
        now = datetime.now(tz=tz) if tz else datetime.now()
        return self.start_time <= now < self.end_time

    @property
    def seconds_to_end(self) -> Optional[float]:
        """Seconds remaining until market close."""
        if self.end_time is None:
            return None
        tz = self.end_time.tzinfo
        now = datetime.now(tz=tz) if tz else datetime.now()
        return (self.end_time - now).total_seconds()

    def get_status(self) -> str:
        """Determine market lifecycle status."""
        if self.start_time is None or self.end_time is None:
            return "unknown"
        tz = self.end_time.tzinfo
        now = datetime.now(tz=tz) if tz else datetime.now()
        if now < self.start_time:
            return "upcoming"
        elif now < self.end_time:
            return "active"
        else:
            return "ended"


@dataclass
class OrderbookLevel:
    """Single orderbook level."""
    price: float
    size: float


@dataclass
class TokenOrderbook:
    """Orderbook for a single outcome token."""

    token_id: str
    bids: list[OrderbookLevel] = field(default_factory=list)
    asks: list[OrderbookLevel] = field(default_factory=list)

    @property
    def best_bid(self) -> Optional[float]:
        return max(bid.price for bid in self.bids) if self.bids else None

    @property
    def best_ask(self) -> Optional[float]:
        return min(ask.price for ask in self.asks) if self.asks else None

    @property
    def best_bid_size(self) -> Optional[float]:
        """Size at the best bid level."""
        if not self.bids:
            return None
        best_price = self.best_bid
        if best_price is None:
            return None
        for bid in self.bids:
            if bid.price == best_price:
                return bid.size
        return None

    @property
    def best_ask_size(self) -> Optional[float]:
        """Size at the best ask level."""
        if not self.asks:
            return None
        best_price = self.best_ask
        if best_price is None:
            return None
        for ask in self.asks:
            if ask.price == best_price:
                return ask.size
        return None

    @property
    def spread(self) -> Optional[float]:
        bb = self.best_bid
        ba = self.best_ask
        if bb is not None and ba is not None:
            return ba - bb
        return None

    @property
    def mid_or_one_side(self) -> Optional[float]:
        """Best available probability estimate, even with one-sided book.

        - Both sides: (bid + ask) / 2
        - Ask only (no bids): ask (upper bound on probability)
        - Bid only (no asks): bid (lower bound)
        - Neither: None
        """
        bb = self.best_bid
        ba = self.best_ask
        if bb is not None and ba is not None:
            return (bb + ba) / 2.0
        if ba is not None:
            return ba
        if bb is not None:
            return bb
        return None

    def depth_top_n(self, n: int) -> float:
        """Total USDC value in top N levels (bids + asks combined)."""
        total = 0.0
        for bid in sorted(self.bids, key=lambda x: -x.price)[:n]:
            total += bid.price * bid.size
        for ask in sorted(self.asks, key=lambda x: x.price)[:n]:
            total += ask.price * ask.size
        return total

    def bid_depth_top_n(self, n: int) -> float:
        """USDC value of top N bid levels only."""
        total = 0.0
        for bid in sorted(self.bids, key=lambda x: -x.price)[:n]:
            total += bid.price * bid.size
        return total

    def ask_depth_top_n(self, n: int) -> float:
        """USDC value of top N ask levels only."""
        total = 0.0
        for ask in sorted(self.asks, key=lambda x: x.price)[:n]:
            total += ask.price * ask.size
        return total

    @property
    def order_imbalance(self) -> Optional[float]:
        """(bid_vol - ask_vol) / (bid_vol + ask_vol) for top N levels."""
        bid_vol = self.bid_depth_top_n(10)
        ask_vol = self.ask_depth_top_n(10)
        total = bid_vol + ask_vol
        if total == 0:
            return None
        return (bid_vol - ask_vol) / total


@dataclass
class MarketOrderbook:
    """Combined orderbook for a market (UP + DOWN tokens)."""

    market_id: str
    symbol: str
    up: TokenOrderbook
    down: TokenOrderbook

    # ── UP (YES) side ──
    @property
    def yes_bid(self) -> Optional[float]:
        return self.up.best_bid

    @property
    def yes_ask(self) -> Optional[float]:
        return self.up.best_ask

    @property
    def yes_bid_size(self) -> Optional[float]:
        return self.up.best_bid_size

    @property
    def yes_ask_size(self) -> Optional[float]:
        return self.up.best_ask_size

    @property
    def spread(self) -> Optional[float]:
        """Bid-ask spread on UP token."""
        return self.up.spread

    @property
    def top3_depth(self) -> Optional[float]:
        return self.up.depth_top_n(3)

    @property
    def top10_depth(self) -> Optional[float]:
        return self.up.depth_top_n(10)

    @property
    def order_imbalance(self) -> Optional[float]:
        """Directional pressure on UP token."""
        return self.up.order_imbalance

    # ── DOWN (NO) side ──
    @property
    def no_bid(self) -> Optional[float]:
        return self.down.best_bid

    @property
    def no_ask(self) -> Optional[float]:
        return self.down.best_ask

    @property
    def no_bid_size(self) -> Optional[float]:
        return self.down.best_bid_size

    @property
    def no_ask_size(self) -> Optional[float]:
        return self.down.best_ask_size

    @property
    def no_spread(self) -> Optional[float]:
        """Bid-ask spread on DOWN token."""
        return self.down.spread

    @property
    def no_top3_depth(self) -> Optional[float]:
        return self.down.depth_top_n(3)

    @property
    def no_top10_depth(self) -> Optional[float]:
        return self.down.depth_top_n(10)

    # ── Derived ──
    @property
    def market_probability(self) -> Optional[float]:
        """Best probability estimate (handles one-sided orderbooks).

        - Both sides: (bid + ask) / 2
        - One side only: use available side as estimate
        - Neither: None
        """
        return self.up.mid_or_one_side

    @property
    def microprice(self) -> Optional[float]:
        """Volume-weighted mid: (bid*ask_sz + ask*bid_sz) / (bid_sz + ask_sz).

        Better than simple mid because it weights by the size at each level.
        A 0.50 bid with 10,000 USDC behind it should matter more than a 0.49 ask with 10 USDC.
        """
        yb = self.yes_bid
        ya = self.yes_ask
        yb_sz = self.yes_bid_size
        ya_sz = self.yes_ask_size
        if yb is not None and ya is not None and yb_sz is not None and ya_sz is not None:
            total = yb_sz + ya_sz
            if total > 0:
                return (yb * ya_sz + ya * yb_sz) / total
        # Fall back to simple mid
        return self.market_probability


@dataclass
class Snapshot:
    """One-second snapshot of a market.

    Data quality principles:
    - Every field is independently timestamped (price_timestamp, orderbook_timestamp)
    - data_quality flag lets researchers filter incomplete rows at a glance
    - volatility_sample_count tells you how many observations back each vol estimate
    - oracle fields are honest about their source (currently binance_proxy)
    """

    # ── Identifiers ──
    timestamp: datetime
    symbol: str
    market_id: str
    token_id_up: Optional[str] = None
    token_id_down: Optional[str] = None
    resolution_source: Optional[str] = None

    # ── Time ──
    seconds_to_end: float = 0.0
    seconds_since_start: Optional[float] = None
    market_status: str = "unknown"

    # ── Prices (exchange = Binance) ──
    strike_price: Optional[float] = None
    exchange_price: Optional[float] = None
    exchange_bid: Optional[float] = None
    exchange_ask: Optional[float] = None
    exchange_spread_pct: Optional[float] = None   # (ask-bid)/price — normalized spread
    exchange_source: Optional[str] = None
    price_timestamp: Optional[datetime] = None

    # ── Oracle (Chainlink RTDS → Polymarket settlement reference) ──
    oracle_price: Optional[float] = None
    oracle_exchange_diff: Optional[float] = None
    oracle_source: Optional[str] = None          # "chainlink_rtds" | "binance_proxy"

    # ── Distance ──
    distance_pct_exchange: Optional[float] = None
    distance_pct_oracle: Optional[float] = None

    # ── UP (YES) orderbook ──
    yes_bid: Optional[float] = None
    yes_ask: Optional[float] = None
    yes_bid_size: Optional[float] = None
    yes_ask_size: Optional[float] = None
    market_probability: Optional[float] = None    # simple mid: (bid+ask)/2
    microprice: Optional[float] = None            # volume-weighted: (bid*ask_sz + ask*bid_sz)/(bid_sz+ask_sz)
    spread: Optional[float] = None
    top3_depth: Optional[float] = None
    top10_depth: Optional[float] = None
    order_imbalance: Optional[float] = None

    # ── DOWN (NO) orderbook ──
    no_bid: Optional[float] = None
    no_ask: Optional[float] = None
    no_bid_size: Optional[float] = None
    no_ask_size: Optional[float] = None
    no_spread: Optional[float] = None
    no_top3_depth: Optional[float] = None
    no_top10_depth: Optional[float] = None

    # ── Volatility ──
    volatility_30s: Optional[float] = None
    volatility_60s: Optional[float] = None
    volatility_300s: Optional[float] = None
    volatility_sample_count_30s: Optional[int] = None   # N observations used
    volatility_sample_count_60s: Optional[int] = None
    volatility_sample_count_300s: Optional[int] = None
    returns_30s: Optional[float] = None
    returns_60s: Optional[float] = None
    returns_300s: Optional[float] = None
    distance_sigma: Optional[float] = None

    # ── Jump detection ──
    jump_indicator: bool = False
    jump_size: Optional[float] = None
    jump_direction: Optional[str] = None

    # ── Data quality ──
    data_quality: str = "complete"    # complete | no_orderbook | no_price | stale_price
    orderbook_age_ms: Optional[float] = None  # ms between price read and orderbook arrival

    def to_csv_row(self) -> dict:
        """Convert to flat dict for CSV output."""
        return {
            "timestamp": self.timestamp.isoformat(),
            "symbol": self.symbol,
            "market_id": self.market_id,
            "token_id_up": self.token_id_up,
            "token_id_down": self.token_id_down,
            "resolution_source": self.resolution_source,
            "market_status": self.market_status,
            "seconds_to_end": self.seconds_to_end,
            "seconds_since_start": self.seconds_since_start,
            "strike_price": self.strike_price,
            "exchange_price": self.exchange_price,
            "exchange_bid": self.exchange_bid,
            "exchange_ask": self.exchange_ask,
            "exchange_spread_pct": self.exchange_spread_pct,
            "exchange_source": self.exchange_source,
            "price_timestamp": self.price_timestamp.isoformat() if self.price_timestamp else None,
            "oracle_price": self.oracle_price,
            "oracle_exchange_diff": self.oracle_exchange_diff,
            "oracle_source": self.oracle_source,
            "distance_pct_exchange": self.distance_pct_exchange,
            "distance_pct_oracle": self.distance_pct_oracle,
            "yes_bid": self.yes_bid,
            "yes_ask": self.yes_ask,
            "yes_bid_size": self.yes_bid_size,
            "yes_ask_size": self.yes_ask_size,
            "market_probability": self.market_probability,
            "microprice": self.microprice,
            "spread": self.spread,
            "top3_depth": self.top3_depth,
            "top10_depth": self.top10_depth,
            "order_imbalance": self.order_imbalance,
            "no_bid": self.no_bid,
            "no_ask": self.no_ask,
            "no_bid_size": self.no_bid_size,
            "no_ask_size": self.no_ask_size,
            "no_spread": self.no_spread,
            "no_top3_depth": self.no_top3_depth,
            "no_top10_depth": self.no_top10_depth,
            "volatility_30s": self.volatility_30s,
            "volatility_60s": self.volatility_60s,
            "volatility_300s": self.volatility_300s,
            "volatility_sample_count_30s": self.volatility_sample_count_30s,
            "volatility_sample_count_60s": self.volatility_sample_count_60s,
            "volatility_sample_count_300s": self.volatility_sample_count_300s,
            "returns_30s": self.returns_30s,
            "returns_60s": self.returns_60s,
            "returns_300s": self.returns_300s,
            "distance_sigma": self.distance_sigma,
            "jump_indicator": self.jump_indicator,
            "jump_size": self.jump_size,
            "jump_direction": self.jump_direction,
            "data_quality": self.data_quality,
            "orderbook_age_ms": self.orderbook_age_ms,
        }

    CSV_COLUMNS = [
        # Identifiers
        "timestamp", "symbol", "market_id",
        "token_id_up", "token_id_down", "resolution_source",
        # Time
        "market_status", "seconds_to_end", "seconds_since_start",
        # Exchange prices
        "strike_price",
        "exchange_price", "exchange_bid", "exchange_ask", "exchange_spread_pct",
        "exchange_source", "price_timestamp",
        # Oracle prices
        "oracle_price", "oracle_exchange_diff", "oracle_source",
        # Distance
        "distance_pct_exchange", "distance_pct_oracle",
        # UP (YES) orderbook
        "yes_bid", "yes_ask", "yes_bid_size", "yes_ask_size",
        "market_probability", "microprice", "spread",
        "top3_depth", "top10_depth", "order_imbalance",
        # DOWN (NO) orderbook
        "no_bid", "no_ask", "no_bid_size", "no_ask_size",
        "no_spread", "no_top3_depth", "no_top10_depth",
        # Volatility (with sample counts)
        "volatility_30s", "volatility_60s", "volatility_300s",
        "volatility_sample_count_30s", "volatility_sample_count_60s", "volatility_sample_count_300s",
        "returns_30s", "returns_60s", "returns_300s",
        "distance_sigma",
        # Jump detection
        "jump_indicator", "jump_size", "jump_direction",
        # Data quality
        "data_quality", "orderbook_age_ms",
    ]


@dataclass
class SettlementRecord:
    """Record of a completed market."""

    symbol: str
    market_id: str
    strike_price: Optional[float]
    settlement_price: Optional[float]
    market_result: str  # "YES_WIN", "NO_WIN", or "UNKNOWN"
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    settled_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
