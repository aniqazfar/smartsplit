"""UDP behaviour: relaying, expiry, and graceful degradation under 30% packet loss."""
import asyncio
import json
import unittest

from server.udp_presence import start_presence


class Probe(asyncio.DatagramProtocol):
    def __init__(self):
        self.received = []
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        self.received.append(json.loads(data))

    def send(self, server_addr, **msg):
        self.transport.sendto(json.dumps(msg).encode(), server_addr)

    def of_type(self, mtype):
        return [m for m in self.received if m["type"] == mtype]


class PresenceTests(unittest.IsolatedAsyncioTestCase):
    async def start(self, **kwargs):
        self.server, self.server_transport = await start_presence("127.0.0.1", 0, **kwargs)
        self.addr = self.server_transport.get_extra_info("sockname")
        loop = asyncio.get_running_loop()
        self.probes = []
        for _ in range(2):
            _, probe = await loop.create_datagram_endpoint(Probe, local_addr=("127.0.0.1", 0))
            self.probes.append(probe)
        return self.probes

    async def asyncTearDown(self):
        self.server.reaper_task.cancel()
        self.server_transport.close()
        for probe in self.probes:
            probe.transport.close()

    async def test_presence_typing_relay_and_leave(self):
        a, b = await self.start(interval=0.1)
        a.send(self.addr, type="HEARTBEAT", room="ROOM1", user="alice")
        b.send(self.addr, type="HEARTBEAT", room="ROOM1", user="bob")
        await asyncio.sleep(0.3)
        self.assertEqual(a.of_type("PRESENCE")[-1]["users"], ["alice", "bob"])

        a.send(self.addr, type="TYPING", room="ROOM1", user="alice")
        a.send(self.addr, type="PULSE", room="ROOM1", user="alice", kind="hover", target="o1")
        await asyncio.sleep(0.2)
        self.assertEqual(b.of_type("TYPING")[0]["user"], "alice")
        self.assertEqual(b.of_type("PULSE")[0]["target"], "o1")
        self.assertEqual(a.of_type("TYPING"), [])          # not echoed to the sender

        a.send(self.addr, type="LEAVE", room="ROOM1", user="alice")
        await asyncio.sleep(0.3)
        self.assertEqual(b.of_type("PRESENCE")[-1]["users"], ["bob"])

    async def test_silent_user_goes_offline(self):
        a, b = await self.start(interval=0.1, timeout=0.5)
        a.send(self.addr, type="HEARTBEAT", room="ROOM2", user="alice")
        for _ in range(12):                                 # bob keeps beating, alice goes quiet
            b.send(self.addr, type="HEARTBEAT", room="ROOM2", user="bob")
            await asyncio.sleep(0.1)
        self.assertEqual(b.of_type("PRESENCE")[-1]["users"], ["bob"])

    async def test_app_still_works_with_30_percent_packet_loss(self):
        a, b = await self.start(interval=0.1, timeout=1.0, drop_rate=0.3, seed=1)
        sent = 200
        for i in range(sent):
            a.send(self.addr, type="HEARTBEAT", room="ROOM3", user="alice")
            b.send(self.addr, type="HEARTBEAT", room="ROOM3", user="bob")
            a.send(self.addr, type="TYPING", room="ROOM3", user="alice")
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.3)

        delivered = len(b.of_type("TYPING"))
        ratio = delivered / sent
        print(f"\n  UDP loss test: {delivered}/{sent} TYPING packets arrived ({ratio:.0%}), "
              f"server dropped {self.server.stats['dropped']}/{self.server.stats['received']}")
        self.assertTrue(0.5 < ratio < 0.9, ratio)              # roughly 70% get through...
        self.assertEqual(b.of_type("PRESENCE")[-1]["users"], ["alice", "bob"])   # ...and presence is still correct


if __name__ == "__main__":
    unittest.main()
