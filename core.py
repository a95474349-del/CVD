import asyncio
import json
import logging
from collections import deque

import websockets

log = logging.getLogger("core")
STABLE = {"USDC", "FDUSD", "TUSD", "USDP", "DAI", "BUSD", "EUR", "AEUR", "USDE", "XUSD",
          "PYUSD", "USD1", "EURI", "UST", "RLUSD"}


def ok_symbol(s: str) -> bool:
    if not s.endswith("USDT"):
        return False
    b = s[:-4]
    return bool(b) and b.isascii() and b not in STABLE and not b.endswith(("DOWN", "BULL", "BEAR"))


class Coin:
    __slots__ = ("hist", "price", "q24", "avg_min", "ret1h", "rv5")

    def __init__(self):
        self.hist = deque(maxlen=720)   # (ts, precio, vol24h) cada ~10s = 2h
        self.price = 0.0
        self.q24 = 0.0
        self.avg_min = 0.0
        self.ret1h = None
        self.rv5 = 1.0


COINS: dict[str, Coin] = {}   # clave "S:BTCUSDT" (spot) o "F:BTCUSDT" (futuros)


def find(base: str):
    for k in (f"S:{base}USDT", f"F:{base}USDT", f"F:1000{base}USDT"):
        if k in COINS:
            return COINS[k]
    return None


async def run_ws(url: str, handler):
    backoff = 1
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=None) as ws:
                log.info("conectado %s", url[:70])
                backoff = 1
                async for raw in ws:
                    try:
                        handler(json.loads(raw))
                    except Exception:
                        log.exception("handler")
        except Exception as e:
            log.warning("ws caido (%s). reintento en %ss", e, backoff)
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 60)
