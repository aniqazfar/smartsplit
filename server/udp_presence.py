"""SmartSplit UDP presence server.

Carries everything that is worthless a second later: heartbeats, "is typing",
and live "pulse" reactions (hovering a poll option, emoji). UDP is fire-and-forget:
no handshake, no retransmission, no ordering. If a packet is lost we simply do
not care - the next heartbeat / typing packet repairs the picture.

Packets (one JSON object per datagram, <= 1 KB):
  client -> server  HEARTBEAT | TYPING | PULSE | LEAVE   {type, room, user, ...}
  server -> client  PRESENCE {room, users:[...]}  (every `interval` seconds)
                    TYPING / PULSE relayed to the other people in the room
"""
import asyncio
import json
import logging
import random
import re
import time

from . import config

log = logging.getLogger("presence")

MAX_DATAGRAM = 1024
TYPES = {"HEARTBEAT", "TYPING", "PULSE", "LEAVE"}
ROOM_RE = re.compile(r"^[A-Z0-9]{3,12}$")


def clean(value, max_len):
    return value[:max_len] if isinstance(value, str) else None


class PresenceServer(asyncio.DatagramProtocol):
    def __init__(self, drop_rate=0.0, timeout=5.0, interval=1.0, seed=None):
        self.drop_rate = drop_rate
        self.timeout = timeout          # offline after this many silent seconds
        self.interval = interval        # how often PRESENCE is broadcast
        self.rng = random.Random(seed)
        self.rooms = {}                 # room -> {user: [addr, last_seen]}
        self.transport = None
        self.reaper_task = None
        self.stats = {"received": 0, "dropped": 0, "relayed": 0}

    def connection_made(self, transport):
        self.transport = transport

    # ---- receiving
    def datagram_received(self, data, addr):
        self.stats["received"] += 1
        if self.drop_rate and self.rng.random() < self.drop_rate:
            self.stats["dropped"] += 1   # simulated network loss
            return
        if len(data) > MAX_DATAGRAM:
            return
        try:
            msg = json.loads(data)
        except ValueError:
            return
        if not isinstance(msg, dict):
            return
        mtype, room, user = msg.get("type"), msg.get("room"), clean(msg.get("user"), 20)
        if mtype not in TYPES or not isinstance(room, str) or not user:
            return
        room = room.upper()
        if not ROOM_RE.match(room):
            return

        members = self.rooms.setdefault(room, {})
        if mtype == "LEAVE":
            if members.pop(user, None) is not None:
                self.broadcast_presence(room)
            return

        is_new = user not in members
        members[user] = [addr, time.monotonic()]   # also tracks address changes
        if is_new:
            self.broadcast_presence(room)

        if mtype in ("TYPING", "PULSE"):
            out = {"type": mtype, "room": room, "user": user,
                   "kind": clean(msg.get("kind"), 16),
                   "target": clean(msg.get("target"), 40),
                   "emoji": clean(msg.get("emoji"), 8)}
            payload = json.dumps(out, separators=(",", ":")).encode()
            for other, (other_addr, _) in members.items():
                if other != user:
                    self.transport.sendto(payload, other_addr)
                    self.stats["relayed"] += 1

    # ---- sending
    def broadcast_presence(self, room):
        members = self.rooms.get(room, {})
        payload = json.dumps({"type": "PRESENCE", "room": room, "users": sorted(members)},
                             separators=(",", ":")).encode()
        for addr, _ in members.values():
            self.transport.sendto(payload, addr)

    async def reaper(self):
        """Expire silent users and re-broadcast presence (heals lost packets)."""
        while True:
            await asyncio.sleep(self.interval)
            now = time.monotonic()
            for room in list(self.rooms):
                members = self.rooms[room]
                for user in [u for u, (_, seen) in members.items() if now - seen > self.timeout]:
                    del members[user]
                self.broadcast_presence(room)
                if not members:
                    del self.rooms[room]


async def start_presence(host=config.HOST, port=config.UDP_PORT, **kwargs):
    loop = asyncio.get_running_loop()
    protocol = PresenceServer(**kwargs)
    transport, _ = await loop.create_datagram_endpoint(lambda: protocol, local_addr=(host, port))
    protocol.reaper_task = asyncio.create_task(protocol.reaper())
    return protocol, transport


async def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    protocol, transport = await start_presence(drop_rate=config.UDP_DROP_RATE)
    log.info("UDP presence listening on %s (simulated drop rate %.0f%%)",
             transport.get_extra_info("sockname"), config.UDP_DROP_RATE * 100)
    await asyncio.Event().wait()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
