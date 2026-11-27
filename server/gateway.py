"""SmartSplit gateway: bridges the browser (WebSocket) to the raw TCP/UDP servers.

Browsers cannot open raw TCP or UDP sockets, so for each WebSocket connection the
gateway opens:
  * one TCP connection to the ledger  (reliable path)
  * one UDP socket to the presence server (fast path)
and relays messages both ways. It also serves the static web UI.

Browser <-> gateway envelope:  {"proto": "tcp" | "udp", "msg": {...}}
Gateway -> browser only:       {"proto": "sys", "event": "tcp_closed" | "ledger_unavailable"}
"""
import asyncio
import json
import logging
import pathlib

from aiohttp import WSMsgType, web

from . import config

log = logging.getLogger("gateway")
CLIENT_DIR = pathlib.Path(__file__).resolve().parent.parent / "client"
NO_CACHE = {"Cache-Control": "no-cache"}


class UdpRelay(asyncio.DatagramProtocol):
    """Receives datagrams from the presence server and queues them for the browser."""

    def __init__(self, outbox):
        self.outbox = outbox

    def datagram_received(self, data, addr):
        try:
            self.outbox.put_nowait({"proto": "udp", "msg": json.loads(data)})
        except ValueError:
            pass


async def ws_handler(request):
    ws = web.WebSocketResponse(heartbeat=20, max_msg_size=64 * 1024)
    await ws.prepare(request)
    outbox = asyncio.Queue()

    try:
        reader, writer = await asyncio.open_connection(
            config.LEDGER_HOST, config.TCP_PORT, limit=4 * 1024 * 1024)
    except OSError:
        await ws.send_json({"proto": "sys", "event": "ledger_unavailable"})
        await ws.close()
        return ws

    loop = asyncio.get_running_loop()
    udp, _ = await loop.create_datagram_endpoint(
        lambda: UdpRelay(outbox), remote_addr=(config.PRESENCE_HOST, config.UDP_PORT))
    ident = {}

    async def sender():
        while True:
            await ws.send_str(json.dumps(await outbox.get()))

    async def pump_tcp():
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                outbox.put_nowait({"proto": "tcp", "msg": json.loads(line)})
        except (ConnectionError, ValueError):
            pass
        outbox.put_nowait({"proto": "sys", "event": "tcp_closed"})
        await asyncio.sleep(0.2)   # let the notice flush
        await ws.close()

    tasks = [asyncio.create_task(sender()), asyncio.create_task(pump_tcp())]
    try:
        async for frame in ws:
            if frame.type != WSMsgType.TEXT:
                continue
            try:
                envelope = json.loads(frame.data)
                proto, payload = envelope["proto"], envelope["msg"]
            except (ValueError, KeyError, TypeError):
                continue
            if not isinstance(payload, dict):
                continue
            if proto == "tcp":
                writer.write(json.dumps(payload, separators=(",", ":")).encode() + b"\n")
            elif proto == "udp":
                ident["room"], ident["user"] = payload.get("room"), payload.get("user")
                udp.sendto(json.dumps(payload, separators=(",", ":")).encode())
    finally:
        if ident.get("room") and ident.get("user"):   # tell others we left
            udp.sendto(json.dumps({"type": "LEAVE", "room": ident["room"],
                                   "user": ident["user"]}).encode())
        udp.close()
        writer.close()
        for task in tasks:
            task.cancel()
    return ws


async def index(request):
    return web.FileResponse(CLIENT_DIR / "index.html", headers=NO_CACHE)


def create_app():
    app = web.Application()
    app.router.add_get("/", index)
    app.router.add_get("/ws", ws_handler)
    app.router.add_static("/", CLIENT_DIR, append_version=False)
    return app


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    web.run_app(create_app(), host=config.HOST, port=config.HTTP_PORT)
