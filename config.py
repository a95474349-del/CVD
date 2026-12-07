import os
from dataclasses import dataclass, field


def _f(n, d):
    return float(os.getenv(n, d))


@dataclass
class Config:
    token: str = os.getenv("TELEGRAM_BOT_TOKEN", "")
    chat_id: str = os.getenv("TELEGRAM_CHAT_ID", "")
    binance_ws: str = os.getenv("BINANCE_WS", "wss://stream.binance.com:9443")
    binance_fws: str = os.getenv("BINANCE_FWS", "wss://fstream.binance.com")
    binance_rest_f: str = os.getenv("BINANCE_REST_F", "https://fapi.binance.com")

    min_q24: float = _f("MIN_Q24", "2000000")
    sweep_secs: int = int(os.getenv("SWEEP_SECS", "10"))
    move_5m: float = _f("MOVE_5M", "3")
    rvol_5m: float = _f("RVOL_5M", "3")
    move_1m: float = _f("MOVE_1M", "1.5")
    rvol_1m: float = _f("RVOL_1M", "5")
    stealth_rvol: float = _f("STEALTH_RVOL", "6")
    theme_pct: float = _f("THEME_PCT", "3")
    theme_min: int = int(os.getenv("THEME_MIN", "3"))
    funding_pct: float = _f("FUNDING_PCT", "0.1")

    whale_min: float = _f("WHALE_MIN", "30000")
    whale_max: float = _f("WHALE_MAX", "1000000")
    whale_frac: float = 0.0003            # umbral = 0.03% del volumen 24h, entre min y max
    flow_min: float = _f("FLOW_MIN", "150000")
    flow_ratio: float = _f("FLOW_RATIO", "3")
    flow_imbalance: float = _f("FLOW_IMBALANCE", "0.6")
    algo_min_trades: int = int(os.getenv("ALGO_MIN_TRADES", "60"))
    liq_usd: float = _f("LIQ_USD", "250000")
    track_ttl: int = int(os.getenv("TRACK_TTL", "600"))
    max_alerts_min: int = int(os.getenv("MAX_ALERTS_MIN", "20"))
    pinned: list = field(default_factory=lambda: [
        s.strip().lower() for s in os.getenv(
            "PINNED", "btcusdt,ethusdt,solusdt,bnbusdt,xrpusdt").split(",") if s.strip()])


cfg = Config()
