import asyncio
import logging
import time
import httpx
from config import cfg

log = logging.getLogger("notifier")
_tasks: set = set()
_sent: list = []


async def send(text: str) -> None:
    if not cfg.token or not cfg.chat_id:
        log.info("[DRY-RUN] %s", text)
        return
    url = f"https://api.telegram.org/bot{cfg.token}/sendMessage"
    async with httpx.AsyncClient(timeout=15) as c:
        for ch in [text[i:i + 3900] for i in range(0, len(text), 3900)]:
            for _ in range(3):
                try:
                    r = await c.post(url, json={"chat_id": cfg.chat_id, "text": ch,
                                                "parse_mode": "HTML", "disable_web_page_preview": True})
                    if r.status_code == 429:
                        await asyncio.sleep(r.json().get("parameters", {}).get("retry_after", 3))
                        continue
                    if r.status_code >= 400:
                        log.error("Telegram %s: %s", r.status_code, r.text)
                    break
                except Exception as e:
                    log.warning("Telegram error: %s", e)
                    await asyncio.sleep(2)


def notify(text: str) -> None:
    """Fire-and-forget con tope global anti-spam."""
    now = time.time()
    while _sent and _sent[0] < now - 60:
        _sent.pop(0)
    if len(_sent) >= cfg.max_alerts_min:
        log.warning("tope de alertas/min alcanzado, descartada: %s", text[:60])
        return
    _sent.append(now)
    t = asyncio.create_task(send(text))
    _tasks.add(t)
    t.add_done_callback(_tasks.discard)
