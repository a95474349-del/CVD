import asyncio
import logging

from flow import flow_loop
from market import market_loop
from notifier import send

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")


async def main():
    await send("<b>Bot cripto activo</b>\nAnalizando TODOS los pares USDT de Binance (spot + futuros): "
               "movimientos, volumen anomalo, ballenas, algos, liquidaciones, sectores y funding.")
    await asyncio.gather(market_loop(), flow_loop())


if __name__ == "__main__":
    asyncio.run(main())
