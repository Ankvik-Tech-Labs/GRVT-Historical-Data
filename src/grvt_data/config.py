"""Shared runtime settings; deadlines use the monotonic clock."""

import time
from dataclasses import dataclass
from pathlib import Path

Instrument = dict[str, object]
Trade = dict[str, object]
# ``--datasets all``: every public dataset except order-book depth.
PUBLIC_DATASETS = (
    "trades",
    "ohlcv",
    "funding",
    "ticker",
    "metadata",
    "ohlcv_extra",
)
# Kept for callers that named the full set explicitly.
LEGACY_PUBLIC_DATASETS = PUBLIC_DATASETS
# Ticks plus all candle views, without funding/ticker/metadata.
CANDLE_DATASETS = ("trades", "ohlcv", "ohlcv_extra")


@dataclass(frozen=True)
class Config:
    data_dir: Path = Path("data")
    repo: str = "Ankvik-Tech-Labs/GRVT-Historical-Data"
    rest_url: str = "https://market-data.grvt.io"
    ws_url: str = "wss://market-data.grvt.io/ws/full"
    depth_rate_ms: int = 100
    depth_discovery_interval_seconds: float = 60.0
    requests_per_second: float = 2.0
    request_timeout_seconds: float = 30.0
    max_retries: int = 4
    trade_page_limit: int = 1000
    instrument_limit: int = 100000
    warn_free_pct: float = 0.20
    critical_free_pct: float = 0.10
    critical_free_bytes: int = 10 * 1024**3
    hard_stop_free_bytes: int = 2 * 1024**3
    publish_delay_reserve_days: int = 1
    per_date_deadline_seconds: int = 3600
    archive_part_bytes: int = 1024**3 - 1
    release_asset_cap: int = 1000
    trade_indexing_lag_seconds: float = 30.0
    ohlcv_recent_pages: int = 4096
    ohlcv_backfill_pages: int = 128
    ohlcv_budget_seconds: float = 1800.0
    market_page_budget: int = 2200
    market_budget_seconds: float = 1500.0
    datasets: tuple[str, ...] = ("trades", "depth")
    # Guardrails against unbounded re-sealing of days that cannot complete.
    # Older incomplete days are re-sealed at most once per backoff window and
    # never once older than max_retry_age_days. Yesterday and unfinished
    # (sealed but unpublished) revisions are exempt.
    retry_backoff_seconds: float = 24 * 3600.0
    max_retry_age_days: int = 45
    # GRVT's own staging budget, independent of shared-disk free space. New
    # revisions are not sealed while staging exceeds it; collected canonical
    # data stays in place and is sealed once publication frees space.
    staging_budget_bytes: int = 40 * 1024**3
    # A revision is not staged when the day's release lacks this much asset
    # headroom under release_asset_cap (it could never be published).
    release_headroom_assets: int = 150

    def __post_init__(self):
        # JSON worker payloads contain lists; normalize them at the boundary.
        object.__setattr__(self, "datasets", tuple(self.datasets))
        if self.retry_backoff_seconds < 0 or self.max_retry_age_days < 1:
            raise ValueError("retry backoff must be >= 0 and max age >= 1 day")
        if self.staging_budget_bytes < 1024**3:
            raise ValueError("staging_budget_bytes must be at least 1 GiB")
        if not 0 <= self.release_headroom_assets < self.release_asset_cap:
            raise ValueError("release_headroom_assets must be below release_asset_cap")
        if self.datasets not in (
            ("trades",),
            ("trades", "depth"),
            ("trades", "ohlcv"),
            CANDLE_DATASETS,
            PUBLIC_DATASETS,
        ):
            raise ValueError(
                "datasets must be trades, trades,depth, trades,ohlcv, trades,ohlcv,ohlcv_extra or all"
            )

        if (
            self.ohlcv_recent_pages < 1
            or self.ohlcv_backfill_pages < 1
            or self.ohlcv_budget_seconds <= 0
        ):
            raise ValueError("OHLCV budgets must be positive")
        if self.market_page_budget < 1 or self.market_budget_seconds <= 0:
            raise ValueError("market data budgets must be positive")

    @property
    def market_enabled(self):
        return bool({"funding", "ohlcv_extra"}.intersection(self.datasets))

    @property
    def ohlcv_enabled(self):
        return "ohlcv" in self.datasets

    @property
    def depth_enabled(self):
        return "depth" in self.datasets


class DeadlineExceeded(TimeoutError):
    pass


def remaining_seconds(deadline: float | None, maximum: float = 30) -> float:
    remaining = (
        maximum if deadline is None else min(maximum, deadline - time.monotonic())
    )
    if remaining <= 0:
        raise DeadlineExceeded("per-date monotonic deadline exceeded")
    return remaining
