"""End to end: two simulated browsers -> gateway -> ledger (TCP) + presence (UDP)."""
import asyncio
import json
import unittest

import aiohttp
from aiohttp.test_utils import TestServer

from server import config
from server.gateway import create_app
from server.tcp_ledger import start_server
from server.udp_presence import start_presence


class Browser:
    def __init__(self, ws, room, user):
        self.ws, self.room, self.user = ws, room, user
        self.inbox = []

    async def send(self, proto, **msg):
        if proto == "udp":
            msg.update(room=self.room, user=self.user)
        await self.ws.send_str(json.dumps({"proto": proto, "msg": msg}))

    async def until(self, predicate, timeout=3.0):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            for msg in self.inbox:
                if predicate(msg):
                    return msg
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise AssertionError("timed out waiting for message")
            frame = await asyncio.wait_for(self.ws.receive(), remaining)
            self.inbox.append(json.loads(frame.data))


class GatewayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        _, self.tcp = await start_server("127.0.0.1", 0)
        self.presence, self.udp = await start_presence("127.0.0.1", 0, interval=0.1)
        self.saved = (config.TCP_PORT, config.UDP_PORT, config.LEDGER_HOST, config.PRESENCE_HOST)
        config.TCP_PORT = self.tcp.sockets[0].getsockname()[1]
        config.UDP_PORT = self.udp.get_extra_info("sockname")[1]
        config.LEDGER_HOST = config.PRESENCE_HOST = "127.0.0.1"
        self.gateway = TestServer(create_app())
        await self.gateway.start_server()
        self.session = aiohttp.ClientSession()

    async def asyncTearDown(self):
        await self.session.close()
        await self.gateway.close()
        self.presence.reaper_task.cancel()
        self.udp.close()
        self.tcp.close()
        await self.tcp.wait_closed()
        config.TCP_PORT, config.UDP_PORT, config.LEDGER_HOST, config.PRESENCE_HOST = self.saved

    async def browser(self, user):
        ws = await self.session.ws_connect(self.gateway.make_url("/ws"))
        b = Browser(ws, "DEMO42", user)
        await b.send("tcp", type="JOIN_ROOM", request_id=f"join-{user}", room="DEMO42", user=user)
        await b.until(lambda m: m["proto"] == "tcp" and m["msg"]["type"] == "JOINED")
        return b

    async def test_full_flow(self):
        alice = await self.browser("alice")
        bob = await self.browser("bob")

        # TCP path: alice adds a dish, bob sees the new state
        await alice.send("tcp", type="ADD_ITEM", request_id="r1", name="Pizza",
                         price_cents=2400, shared_by=["alice", "bob"])
        ack = await alice.until(lambda m: m["proto"] == "tcp" and m["msg"].get("request_id") == "r1")
        self.assertEqual(ack["msg"]["type"], "ACK")
        update = await bob.until(lambda m: m["proto"] == "tcp" and m["msg"]["type"] == "STATE_UPDATE"
                                 and m["msg"]["state"]["items"])
        self.assertEqual(update["msg"]["state"]["split"]["per_person"]["bob"]["total_cents"], 1200)

        # same request_id again -> replayed, not applied twice
        await alice.send("tcp", type="ADD_ITEM", request_id="r1", name="Pizza",
                         price_cents=2400, shared_by=["alice", "bob"])
        await alice.until(lambda m: m["proto"] == "tcp" and m["msg"].get("duplicate") is True)

        # UDP path: presence + typing relayed to the other browser
        await alice.send("udp", type="HEARTBEAT")
        await bob.send("udp", type="HEARTBEAT")
        await bob.until(lambda m: m["proto"] == "udp" and m["msg"]["type"] == "PRESENCE"
                        and m["msg"]["users"] == ["alice", "bob"])
        await alice.send("udp", type="TYPING")
        typing = await bob.until(lambda m: m["proto"] == "udp" and m["msg"]["type"] == "TYPING")
        self.assertEqual(typing["msg"]["user"], "alice")

        await alice.ws.close()
        await bob.ws.close()


if __name__ == "__main__":
    unittest.main()
