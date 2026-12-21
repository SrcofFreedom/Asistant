#!/usr/bin/env python3
"""
Link relay: "kor" yönləndirici server.

Cihazlar bura qoşulur, bir-birinin IP-sini bilməli deyil. Server yalnız şifrələnmiş
bayt paketlərini eyni "otaq"dakı digər cihazlara ötürür. Açar serverdə yoxdur,
ona görə mesajları və faylları oxuya bilmir.

İşə salmaq:  python relay.py        (PORT mühit dəyişəni, susmaya görə 8080)
Sağlamlıq yoxlaması: GET /health
"""
import asyncio
import os
import re
import time
from http import HTTPStatus

import websockets

PORT = int(os.environ.get("PORT", "8080"))
MAX_MSG = 2 * 1024 * 1024        # bir paketin maksimum ölçüsü
MAX_ROOM = 4                     # bir otaqda maksimum cihaz
MAX_ROOMS = 10000                # serverin ümumi otaq limiti
RATE_PER_SEC = 100               # bir bağlantı üçün saniyədə paket limiti
ROOM_RE = re.compile(r"^/[A-Za-z0-9_-]{43}$")  # base64url(sha256) = 43 simvol

ROOMS = {}  # otaq yolu -> {bağlantılar}


class Bucket:
    def __init__(self):
        self.tokens = float(RATE_PER_SEC)
        self.last = time.monotonic()

    def allow(self):
        now = time.monotonic()
        self.tokens = min(RATE_PER_SEC, self.tokens + (now - self.last) * RATE_PER_SEC)
        self.last = now
        if self.tokens >= 1:
            self.tokens -= 1
            return True
        return False


async def health(connection, request):
    if request.path == "/health":
        return connection.respond(HTTPStatus.OK, "ok\n")
    return None


async def handler(ws):
    path = ws.request.path
    if not ROOM_RE.match(path):
        await ws.close(4000, "yanlış otaq")
        return
    if path not in ROOMS and len(ROOMS) >= MAX_ROOMS:
        await ws.close(4003, "server dolub")
        return
    room = ROOMS.setdefault(path, set())
    if len(room) >= MAX_ROOM:
        await ws.close(4003, "otaq dolub")
        return
    room.add(ws)
    bucket = Bucket()
    try:
        async for raw in ws:
            if not isinstance(raw, bytes):
                continue  # yalnız ikili paketlər qəbul olunur
            if not bucket.allow():
                await ws.close(4008, "çox sürətli")
                return
            others = [p for p in room if p is not ws]
            if others:
                await asyncio.gather(*(p.send(raw) for p in others), return_exceptions=True)
    except websockets.ConnectionClosed:
        pass
    finally:
        room.discard(ws)
        if not room:
            ROOMS.pop(path, None)


async def main():
    async with websockets.serve(handler, "0.0.0.0", PORT, max_size=MAX_MSG,
                                process_request=health, ping_interval=20, ping_timeout=40):
        print(f"relay işləyir: port {PORT}", flush=True)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
