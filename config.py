import os
from dataclasses import dataclass, field


def _f(n, d):
    return float(os.getenv(n, d))


def _s(n, d=""):
    """Lee una variable de entorno y la limpia (espacios, comillas, saltos de linea)."""
    return os.getenv(n, d).strip().strip("\"'").strip()


def _b(n, d="0"):
    return os.getenv(n, d).strip().lower() in ("1", "true", "yes", "on", "si")


def _set(n, d):
    return {x.strip().upper() for x in os.getenv(n, d).split(",") if x.strip()}


# Activos no-cripto (acciones, metales, divisas, indices) que Binance lista como perpetuos.
DEFAULT_EXCLUDE = ("XAU,XAG,XPT,XPD,EUR,GBP,BTCDOM,DEFI,TSLA,NVDA,AAPL,AMZN,GOOGL,MSFT,META,"
                   "COIN,MSTR,CRCL,HOOD,PLTR,INTC,QQQ,SPY,NBIS,SNDK,SOXS")


@dataclass
class Config:
    token: str = _s("TELEGRAM_BOT_TOKEN").removeprefix("bot")
    chat_id: str = _s("TELEGRAM_CHAT_ID")
    binance_fws: str = os.getenv("BINANCE_FWS", "wss://fstream.binance.com")
    binance_rest_f: str = os.getenv("BINANCE_REST_F", "https://fapi.binance.com")

    # --- universo ---
    min_q24: float = _f("MIN_Q24", "20000000")          # solo futuros liquidos
    sweep_secs: int = int(os.getenv("SWEEP_SECS", "10"))
    exclude: set = field(default_factory=lambda: _set("EXCLUDE", DEFAULT_EXCLUDE))
    pinned: list = field(default_factory=lambda: [
        s.strip().lower() for s in os.getenv(
            "PINNED", "btcusdt,ethusdt,solusdt,bnbusdt,xrpusdt").split(",") if s.strip()])

    # --- SETUP 5m (unica alerta de entrada) ---
    move_5m: float = _f("MOVE_5M", "2.0")                # % minimo en 5m
    max_move_5m: float = _f("MAX_MOVE_5M", "8")          # no perseguir movimientos ya extendidos
    rvol_5m: float = _f("RVOL_5M", "4")                  # volumen 5m vs normal
    min_move_1m: float = _f("MIN_MOVE_1M", "0.2")        # el ultimo minuto debe seguir la direccion
    confirm_imb: float = _f("CONFIRM_IMB", "0.35")       # desbalance agresivo minimo post-senal
    confirm_secs_min: int = int(os.getenv("CONFIRM_SECS_MIN", "15"))
    confirm_secs_max: int = int(os.getenv("CONFIRM_SECS_MAX", "90"))
    flow_min: float = _f("FLOW_MIN", "100000")           # USD minimos en la ventana de confirmacion
    flow_ratio: float = _f("FLOW_RATIO", "2")
    setup_cool: int = int(os.getenv("SETUP_COOL", "1200"))   # 20 min por par
    max_alerts_min: int = int(os.getenv("MAX_ALERTS_MIN", "8"))

    # --- alertas secundarias: APAGADAS por defecto (activar con =1) ---
    whale_alerts: bool = _b("WHALE_ALERTS")
    flow_alerts: bool = _b("FLOW_ALERTS")
    algo_alerts: bool = _b("ALGO_ALERTS")
    stealth_alerts: bool = _b("STEALTH_ALERTS")
    liq_single: bool = _b("LIQ_SINGLE")
    theme_alerts: bool = _b("THEME_ALERTS")
    funding_alerts: bool = _b("FUNDING_ALERTS")

    stealth_rvol: float = _f("STEALTH_RVOL", "8")
    theme_pct: float = _f("THEME_PCT", "3")
    theme_min: int = int(os.getenv("THEME_MIN", "3"))
    funding_pct: float = _f("FUNDING_PCT", "0.1")
    whale_min: float = _f("WHALE_MIN", "100000")
    whale_max: float = _f("WHALE_MAX", "1000000")
    whale_frac: float = 0.0003
    flow_imbalance: float = _f("FLOW_IMBALANCE", "0.6")
    algo_min_trades: int = int(os.getenv("ALGO_MIN_TRADES", "60"))
    liq_usd: float = _f("LIQ_USD", "500000")
    liq_cascade: float = _f("LIQ_CASCADE", "1000000")    # cascada 60s (siempre activa)
    track_ttl: int = int(os.getenv("TRACK_TTL", "600"))


cfg = Config()
