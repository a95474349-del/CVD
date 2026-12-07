"""Barrido de TODOS los perpetuos USDT de Binance Futures via !miniTicker@arr (1 msg/s).
Detecta candidatos a SETUP 5m (movimiento + volumen + continuidad) y los pasa a flow.watch()
para confirmarlos con el flujo de operaciones. Sectores, funding y 'sin precio' son opcionales.
"""
import asyncio
import logging
import time

import httpx

import flow
from config import cfg
from core import COINS, Coin, find, ok_symbol, run_ws
from notifier import notify
from themes import THEMES

log = logging.getLogger("market")
SYMCOOL: dict = {}
THEME_STATE: dict = {}


def cool_ok(sym, typ, secs):
    now = time.time()
    if now - SYMCOOL.get((sym, typ), 0) < secs:
        return False
    SYMCOOL[(sym, typ)] = now
    return True


def make_handler(mkt: str):
    def h(msg):
        if not isinstance(msg, list):
            return
        for d in msg:
            s = d.get("s", "")
            if not ok_symbol(s):
                continue
            k = f"{mkt}:{s}"
            c = COINS.get(k) or COINS.setdefault(k, Coin())
            c.price, c.q24 = float(d["c"]), float(d["q"])
    return h


def _ago(hist, now, secs):
    tgt = now - secs
    for item in reversed(hist):
        if item[0] <= tgt:
            return item
    return None


def fmt(x):
    return f"${x/1e6:,.1f}M" if x >= 1e6 else f"${x/1e3:,.0f}K"


def sweep_once(now: float):
    for k, c in list(COINS.items()):
        if c.price <= 0:
            continue
        c.hist.append((now, c.price, c.q24))
        c.avg_min = c.q24 / 1440
        a60, a300, a1h = _ago(c.hist, now, 60), _ago(c.hist, now, 300), _ago(c.hist, now, 3600)
        c.ret1h = c.price / a1h[1] - 1 if a1h else None
        if not a60 or not a300 or c.q24 < cfg.min_q24 or c.avg_min <= 0:
            continue
        e1, e5 = c.avg_min * (now - a60[0]) / 60, c.avg_min * (now - a300[0]) / 60
        c.rv5 = rv5 = max(c.q24 - a300[2] + e5, 0) / e5
        ch1, ch5 = c.price / a60[1] - 1, c.price / a300[1] - 1
        sym = k.split(":")[1]
        a5 = abs(ch5) * 100

        setup = (cfg.move_5m <= a5 <= cfg.max_move_5m and rv5 >= cfg.rvol_5m
                 and ch1 * ch5 > 0 and abs(ch1) * 100 >= cfg.min_move_1m)
        if setup:
            flow.watch(k, {"dir": 1 if ch5 > 0 else -1, "price": c.price, "origin": a300[1],
                           "ch1": ch1, "ch5": ch5, "rv5": rv5, "q24": c.q24})
        elif cfg.stealth_alerts and rv5 >= cfg.stealth_rvol and a5 < 1.0 and cool_ok(sym, "stealth", 1800):
            notify(f"<b>VOLUMEN ANOMALO SIN PRECIO {sym}</b> [FUT] {c.price:g}\n"
                   f"{rv5:.1f}x el volumen normal en 5m con precio plano ({ch5*100:+.2f}%). 24h {fmt(c.q24)}")
            flow.track(k)


def theme_check():
    bucket = int(time.time() // 3600)
    for name, bases in THEMES.items():
        hits = []
        for b in bases:
            c = find(b)
            if c and c.ret1h is not None and c.q24 >= cfg.min_q24 and c.ret1h * 100 >= cfg.theme_pct:
                hits.append((b, c))
        prev = THEME_STATE.get(name)
        if len(hits) < cfg.theme_min or (prev and prev[0] == bucket and len(hits) <= prev[1]):
            continue
        THEME_STATE[name] = (bucket, len(hits))
        hits.sort(key=lambda x: x[1].ret1h, reverse=True)
        lines = [f"<b>SECTOR CALIENTE: {name}</b> ({len(hits)}/{len(bases)} monedas +{cfg.theme_pct:g}% en 1h)"]
        for b, c in hits:
            lines.append(f"• <b>{b}</b> {c.ret1h*100:+.1f}% 1h | vol {c.rv5:.1f}x | 24h {fmt(c.q24)}")
        notify("\n".join(lines))


async def sweeper():
    n = 0
    while True:
        await asyncio.sleep(cfg.sweep_secs)
        try:
            sweep_once(time.time())
            n += 1
            if cfg.theme_alerts and n % 6 == 0:
                theme_check()
        except Exception:
            log.exception("sweep")


async def funding_loop():
    if not cfg.funding_alerts:
        return
    async with httpx.AsyncClient(timeout=15) as cl:
        while True:
            try:
                data = (await cl.get(cfg.binance_rest_f + "/fapi/v1/premiumIndex")).json()
                for d in data:
                    s = d["symbol"]
                    c = COINS.get("F:" + s)
                    if not c or c.q24 < cfg.min_q24:
                        continue
                    fr = float(d["lastFundingRate"]) * 100
                    idx, mk = float(d["indexPrice"]), float(d["markPrice"])
                    prem = (mk / idx - 1) * 100 if idx else 0
                    if (abs(fr) >= cfg.funding_pct or abs(prem) >= 1.0) and cool_ok(s, "funding", 3600):
                        crowd = "longs saturados" if fr > 0 else "shorts saturados"
                        notify(f"<b>FUNDING EXTREMO {s}</b>: {fr:+.3f}% | prima {prem:+.2f}%\n{crowd}")
            except Exception as e:
                log.warning("funding fallo: %s", e)
            await asyncio.sleep(60)


async def market_loop():
    await asyncio.gather(
        run_ws(f"{cfg.binance_fws}/ws/!miniTicker@arr", make_handler("F")),
        sweeper(), funding_loop(),
    )
