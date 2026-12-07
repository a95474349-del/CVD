import asyncio
import logging
import sys

from config import cfg
from flow import flow_loop
from market import market_loop
from notifier import send

# stdout (no stderr): Railway pinta en ROJO todo lo que sale por stderr, aunque sea INFO.
logging.basicConfig(stream=sys.stdout, level=logging.INFO,
                    format="%(asctime)s %(name)s %(levelname)s %(message)s")
# httpx loguea la URL completa de cada peticion; la de Telegram lleva el TOKEN dentro.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

log = logging.getLogger("main")


async def main():
    if not cfg.token or not cfg.chat_id:
        log.error("FALTAN variables TELEGRAM_BOT_TOKEN y/o TELEGRAM_CHAT_ID en Railway "
                  "-> modo DRY-RUN: las alertas SOLO se escriben en el log, NO llegan a Telegram. "
                  "(token definido=%s, chat_id definido=%s)", bool(cfg.token), bool(cfg.chat_id))
    else:
        log.info("Telegram configurado (chat_id=%s)", cfg.chat_id)
    await send("<b>Bot cripto activo (solo FUTUROS)</b>\nSenal unica: SETUP LONG/SHORT en 5m "
               "(movimiento + volumen + continuidad, confirmado con el flujo de operaciones).\n"
               "Calentamiento ~5 min.")
    await asyncio.gather(market_loop(), flow_loop())


if __name__ == "__main__":
    asyncio.run(main())
