"""Analisis de operaciones (aggTrade) en tiempo real SOLO de los pares 'calientes':
el barrido de mercado detecta anomalias en TODOS los pares y suscribe aqui el que salta.
Detecta: ballenas, empuje por desbalance compra/venta, algos en rebanadas, liquidaciones.
"""
import asyncio
import json
import logging
import statistics  # noqa: F401
import time
from collections import Counter, deque

import websockets

import core
from config import cfg
from core import COINS, run_ws
from notifier import notify

log = logging.getLogger("flow")


def fmt(x: float) -> str:
    return f"${x/1e6:,.2f}M" if x >= 1e6 else f"${x/1e3:,.0f}K"


class Sym:
    def __init__(self):
        self.trades = deque()   # (ts, usd, is_buy, qty)
        self.cool: dict = {}

    def ok(self, key, secs):
        now = time.time()
        if now - self.cool.get(key, 0) < secs:
            return False
        self.cool[key] = now
        return True

    def add(self, ts, usd, is_buy, qty):
        self.trades.append((ts, usd, is_buy, qty))
        while self.trades and self.trades[0][0] < ts - 60:
            self.trades.popleft()


STATES: dict[str, Sym] = {}


class Feed:
    def __init__(self, mkt: str, base: str):
        self.mkt, self.base = mkt, base
        self.subs: dict[str, float] = {}   # stream -> expiracion
        self.ws = None
        self.lock = asyncio.Lock()
        self.id = 0

    async def _cmd(self, method, params):
        if not self.ws or not params:
            return
        async with self.lock:
            self.id += 1
            try:
                await self.ws.send(json.dumps({"method": method, "params": params, "id": self.id}))
            except Exception as e:
                log.warning("cmd %s fallo: %s", method, e)
            await asyncio.sleep(0.15)   # limite 10 msgs/s de control

    def want(self, sym: str, ttl: float):
        stream = f"{sym}@aggTrade"
        new = stream not in self.subs
        self.subs[stream] = max(self.subs.get(stream, 0), time.time() + ttl)
        if new:
            asyncio.create_task(self._cmd("SUBSCRIBE", [stream]))

    async def gc(self):
        while True:
            await asyncio.sleep(30)
            now = time.time()
            dead = [s for s, e in self.subs.items() if e < now]
            for s in dead:
                del self.subs[s]
                STATES.pop(f"{self.mkt}:{s.split('@')[0].upper()}", None)
            if dead:
                await self._cmd("UNSUBSCRIBE", dead)

    async def run(self):
        backoff = 1
        while True:
            try:
                async with websockets.connect(self.base + "/ws", ping_interval=20, ping_timeout=20,
                                              max_size=None) as ws:
                    self.ws, backoff = ws, 1
                    await self._cmd("SUBSCRIBE", list(self.subs))
                    async for raw in ws:
                        m = json.loads(raw)
                        if m.get("e") == "aggTrade":
                            on_trade(self.mkt, m)
            except Exception as e:
                log.warning("feed %s caido (%s)", self.mkt, e)
            self.ws = None
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


FEEDS = {"S": Feed("S", cfg.binance_ws), "F": Feed("F", cfg.binance_fws)}
for _s in cfg.pinned:
    for _f in FEEDS.values():
        _f.subs[f"{_s}@aggTrade"] = float("inf")


def track(key: str, ttl: float = None):
    mkt, sym = key.split(":")
    FEEDS[mkt].want(sym.lower(), ttl or cfg.track_ttl)


def on_trade(mkt: str, d: dict):
    sym = d["s"]
    key = f"{mkt}:{sym}"
    st = STATES.get(key) or STATES.setdefault(key, Sym())
    price, qty = float(d["p"]), float(d["q"])
    usd, ts, is_buy = price * qty, d["T"] / 1000, not d["m"]
    st.add(ts, usd, is_buy, qty)
    coin = COINS.get(key)
    q24 = coin.q24 if coin else 0
    thr = max(cfg.whale_min, min(cfg.whale_max, cfg.whale_frac * q24))
    if usd >= thr and st.ok("whale", 10):
        tag = "SPOT" if mkt == "S" else "FUT"
        notify(f"<b>BALLENA {sym}</b> [{tag}] {'COMPRA' if is_buy else 'VENTA'} agresiva "
               f"{fmt(usd)} a {price:g}  (umbral {fmt(thr)})")


def evaluate(key: str, st: Sym, now: float):
    coin = COINS.get(key)
    if not coin or coin.avg_min <= 0:
        return
    tr = [t for t in st.trades if t[0] >= now - 60]
    if not tr:
        return
    buy = sum(t[1] for t in tr if t[2])
    sell = sum(t[1] for t in tr if not t[2])
    tot = buy + sell
    imb = (buy - sell) / tot
    ratio = tot / coin.avg_min
    mkt, sym = key.split(":")
    tag = "SPOT" if mkt == "S" else "FUT"
    if (ratio >= cfg.flow_ratio and abs(imb) >= cfg.flow_imbalance and tot >= cfg.flow_min
            and st.ok("flow", 300)):
        notify(f"<b>EMPUJE FUERTE {sym}</b> [{tag}]: dominan {'COMPRADORES' if imb > 0 else 'VENDEDORES'}\n"
               f"60s: {fmt(tot)} ({ratio:.1f}x lo normal) | desbalance {imb*100:+.0f}% | "
               f"compra {fmt(buy)} / venta {fmt(sell)}")
    t30 = [t for t in tr if t[0] >= now - 30]
    if len(t30) >= cfg.algo_min_trades:
        vol = sum(t[1] for t in t30)
        sb = sum(1 for t in t30 if t[2]) / len(t30)
        dom = max(sb, 1 - sb)
        qty, cnt = Counter(round(t[3], 3) for t in t30).most_common(1)[0]
        rep = cnt / len(t30)
        if dom >= 0.85 and rep >= 0.3 and vol >= cfg.flow_min * 0.5 and st.ok("algo", 300):
            notify(f"<b>ALGO/BOT {sym}</b> [{tag}]: ejecucion en rebanadas\n{len(t30)} ops/30s, "
                   f"{dom*100:.0f}% {'compras' if sb > 0.5 else 'ventas'}, {rep*100:.0f}% con tamano {qty} "
                   f"| {fmt(vol)} en 30s")


async def evaluator():
    while True:
        await asyncio.sleep(5)
        now = time.time()
        for key, st in list(STATES.items()):
            try:
                evaluate(key, st, now)
            except Exception:
                log.exception("evaluate %s", key)


LIQ: dict = {}
LIQ_COOL: dict = {}


def on_liq(msg: dict):
    o = msg.get("o") or {}
    if not o or not core.ok_symbol(o["s"]):
        return
    sym = o["s"]
    usd = float(o.get("ap") or o.get("p") or 0) * float(o.get("z") or o.get("q") or 0)
    price = float(o.get("ap") or o.get("p") or 0)
    now = time.time()
    dq = LIQ.setdefault(sym, deque())
    dq.append((now, usd, o["S"]))
    while dq and dq[0][0] < now - 60:
        dq.popleft()
    if usd >= cfg.liq_usd and now - LIQ_COOL.get(sym + "e", 0) > 10:
        LIQ_COOL[sym + "e"] = now
        notify(f"<b>LIQUIDACION {sym}</b> {'LONG' if o['S'] == 'SELL' else 'SHORT'} {fmt(usd)} a {price:g}")
        if (f"F:{sym}") in COINS:
            track(f"F:{sym}")
    casc = sum(x[1] for x in dq)
    if casc >= cfg.liq_usd * 4 and now - LIQ_COOL.get(sym + "c", 0) > 300:
        LIQ_COOL[sym + "c"] = now
        lg = sum(x[1] for x in dq if x[2] == "SELL")
        notify(f"<b>CASCADA DE LIQUIDACIONES {sym}</b> 60s: {fmt(casc)} (longs {fmt(lg)} / shorts {fmt(casc-lg)})")


async def flow_loop():
    await asyncio.gather(
        FEEDS["S"].run(), FEEDS["F"].run(), FEEDS["S"].gc(), FEEDS["F"].gc(), evaluator(),
        run_ws(f"{cfg.binance_fws}/ws/!forceOrder@arr", on_liq),
    )
