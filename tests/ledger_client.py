"""Tiny asyncio TCP client for the ledger, shared by the tests."""
import asyncio
import json
import uuid


class LedgerClient:
    def __init__(self, host, port):
        self.host, self.port = host, port
        self.reader = self.writer = None
        self.events = []   # STATE_UPDATE etc. received while waiting for a reply

    async def connect(self):
        self.reader, self.writer = await asyncio.open_connection(self.host, self.port)

    def abort(self):
        """Kill the connection abruptly (simulates a network drop)."""
        if self.writer is not None:
            self.writer.transport.abort()

    async def close(self):
        if self.writer is not None:
            self.writer.close()
            try:
                await self.writer.wait_closed()
            except Exception:
                pass

    async def send_raw(self, data: bytes):
        self.writer.write(data)
        await self.writer.drain()

    async def send(self, msg):
        await self.send_raw((json.dumps(msg) + "\n").encode())

    async def recv(self, timeout=2.0):
        line = await asyncio.wait_for(self.reader.readline(), timeout)
        return json.loads(line) if line else None

    async def request(self, msg, timeout=2.0):
        """Send msg (adding a request_id if missing) and return the matching reply."""
        msg.setdefault("request_id", uuid.uuid4().hex)
        await self.send(msg)
        return await self.wait_reply(msg["request_id"], timeout)

    async def wait_reply(self, request_id, timeout=2.0):
        while True:
            reply = await self.recv(timeout)
            if reply is None:
                raise ConnectionError("connection closed")
            if reply.get("request_id") == request_id:
                return reply
            self.events.append(reply)

    async def join(self, room, user):
        reply = await self.request({"type": "JOIN_ROOM", "room": room, "user": user})
        assert reply["type"] == "JOINED", reply
        return reply
