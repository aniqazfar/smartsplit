import asyncio
import unittest
import uuid

from server.tcp_ledger import start_server
from tests.ledger_client import LedgerClient


class LedgerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.ledger, self.server = await start_server("127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        self.clients = []

    async def asyncTearDown(self):
        for client in self.clients:
            await client.close()
        self.server.close()
        await self.server.wait_closed()

    async def new_client(self, room="TEST1", user="aniq"):
        client = LedgerClient("127.0.0.1", self.port)
        await client.connect()
        self.clients.append(client)
        if user:
            await client.join(room, user)
        return client

    async def add(self, client, name="Pizza", price=2400, sharers=("aniq",), **extra):
        return await client.request({"type": "ADD_ITEM", "name": name, "price_cents": price,
                                     "shared_by": list(sharers), **extra})

    # ---- basics
    async def test_join_and_add_item(self):
        client = await self.new_client()
        ack = await self.add(client)
        self.assertEqual(ack["type"], "ACK")
        self.assertEqual(ack["item_id"], "i1")
        update = await client.recv()
        self.assertEqual(update["type"], "STATE_UPDATE")
        self.assertEqual(update["state"]["split"]["total_cents"], 2400)

    async def test_requires_join(self):
        client = await self.new_client(user=None)
        reply = await client.request({"type": "ADD_ITEM", "name": "x", "price_cents": 1,
                                      "shared_by": ["a"]})
        self.assertEqual(reply["code"], "NOT_JOINED")

    async def test_edit_and_delete(self):
        client = await self.new_client()
        await self.add(client)
        edit = await client.request({"type": "EDIT_ITEM", "item_id": "i1", "price_cents": 3000})
        self.assertEqual(edit["type"], "ACK")
        delete = await client.request({"type": "DELETE_ITEM", "item_id": "i1"})
        self.assertEqual(delete["type"], "ACK")
        missing = await client.request({"type": "DELETE_ITEM", "item_id": "i1"})
        self.assertEqual(missing["code"], "NOT_FOUND")

    # ---- the headline guarantee: no duplicates
    async def test_same_request_id_five_times_adds_one_item(self):
        client = await self.new_client()
        rid = uuid.uuid4().hex
        replies = [await self.add(client, request_id=rid) for _ in range(5)]
        self.assertTrue(all(r["type"] == "ACK" for r in replies))
        self.assertEqual({r["seq"] for r in replies}, {replies[0]["seq"]})
        self.assertEqual([r.get("duplicate", False) for r in replies], [False, True, True, True, True])
        self.assertEqual(len(self.ledger.rooms["TEST1"].items), 1)

    async def test_duplicate_survives_reconnect(self):
        first = await self.new_client()
        rid = uuid.uuid4().hex
        ack1 = await self.add(first, request_id=rid)
        first.abort()                                   # connection dies before the client saw... anything
        second = await self.new_client()                # reconnect, same user
        ack2 = await self.add(second, request_id=rid)   # client retries the same request
        self.assertEqual(ack1["seq"], ack2["seq"])
        self.assertTrue(ack2["duplicate"])
        self.assertEqual(len(self.ledger.rooms["TEST1"].items), 1)

    async def test_request_id_reuse_with_different_payload_rejected(self):
        client = await self.new_client()
        rid = uuid.uuid4().hex
        await self.add(client, request_id=rid, price=100)
        reply = await self.add(client, request_id=rid, price=999)
        self.assertEqual(reply["code"], "REQUEST_ID_REUSED")
        self.assertEqual(len(self.ledger.rooms["TEST1"].items), 1)

    # ---- locking
    async def test_lock_rejects_edits_but_replays_old_acks(self):
        client = await self.new_client()
        rid = uuid.uuid4().hex
        ack = await self.add(client, request_id=rid)
        lock = await client.request({"type": "LOCK_TOTAL"})
        self.assertEqual(lock["total_cents"], 2400)
        rejected = await self.add(client, name="Late dessert")
        self.assertEqual(rejected["code"], "ROOM_LOCKED")
        for msg in ({"type": "EDIT_ITEM", "item_id": "i1", "price_cents": 1},
                    {"type": "DELETE_ITEM", "item_id": "i1"},
                    {"type": "SET_TIP_TAX", "tax_bps": 100}):
            self.assertEqual((await client.request(dict(msg)))["code"], "ROOM_LOCKED")
        replay = await self.add(client, request_id=rid)     # old request still replays fine
        self.assertEqual(replay["seq"], ack["seq"])
        self.assertEqual(len(self.ledger.rooms["TEST1"].items), 1)

    async def test_voting_still_works_after_lock(self):
        client = await self.new_client()
        opt = await client.request({"type": "ADD_OPTION", "label": "Ramen"})
        await client.request({"type": "LOCK_TOTAL"})
        vote = await client.request({"type": "VOTE", "option_id": opt["option_id"]})
        self.assertEqual(vote["type"], "ACK")

    # ---- validation
    async def test_validation(self):
        client = await self.new_client()
        bad = [
            {"price_cents": 12.5}, {"price_cents": -5}, {"price_cents": 0},
            {"price_cents": True}, {"price_cents": "100"}, {"name": ""},
            {"shared_by": []}, {"shared_by": "aniq"}, {"shared_by": [1]},
        ]
        for override in bad:
            msg = {"type": "ADD_ITEM", "name": "x", "price_cents": 100, "shared_by": ["aniq"]}
            msg.update(override)
            reply = await client.request(msg)
            self.assertEqual(reply["code"], "BAD_FIELD", override)
        self.assertEqual(len(self.ledger.rooms["TEST1"].items), 0)

    async def test_bad_json_and_missing_request_id(self):
        client = await self.new_client()
        await client.send_raw(b"this is not json\n")
        self.assertEqual((await client.recv())["code"], "BAD_JSON")
        await client.send({"type": "ADD_ITEM"})
        self.assertEqual((await client.recv())["code"], "BAD_REQUEST_ID")
        await client.send({"type": "NOPE", "request_id": "x"})
        self.assertEqual((await client.recv())["code"], "UNKNOWN_TYPE")

    # ---- TCP is a stream: framing
    async def test_message_split_across_writes(self):
        client = await self.new_client()
        raw = (b'{"type":"ADD_ITEM","request_id":"split1","name":"Soup",'
               b'"price_cents":500,"shared_by":["aniq"]}\n')
        await client.send_raw(raw[:20])
        await asyncio.sleep(0.05)
        await client.send_raw(raw[20:])
        reply = await client.wait_reply("split1")
        self.assertEqual(reply["type"], "ACK")

    async def test_two_messages_in_one_write(self):
        client = await self.new_client()
        one = b'{"type":"ADD_ITEM","request_id":"m1","name":"A","price_cents":100,"shared_by":["aniq"]}\n'
        two = b'{"type":"ADD_ITEM","request_id":"m2","name":"B","price_cents":200,"shared_by":["aniq"]}\n'
        await client.send_raw(one + two)
        self.assertEqual((await client.wait_reply("m1"))["seq"] + 1, (await client.wait_reply("m2"))["seq"])
        self.assertEqual(len(self.ledger.rooms["TEST1"].items), 2)

    # ---- multi-user
    async def test_broadcast_to_other_clients_and_catch_up(self):
        alice = await self.new_client(user="alice")
        bob = await self.new_client(user="bob")
        await self.add(alice, sharers=("alice", "bob"))
        seen = []
        for _ in range(3):   # bob sees the item update (and possibly a join notice)
            try:
                seen.append(await bob.recv(timeout=0.5))
            except asyncio.TimeoutError:
                break
        self.assertTrue(any(m["type"] == "STATE_UPDATE" and m["state"]["items"] for m in seen))
        await self.new_client(user="carol")
        # a late joiner gets the full current state inside JOINED (this is the catch-up path)
        fresh = LedgerClient("127.0.0.1", self.port)
        await fresh.connect()
        self.clients.append(fresh)
        state = (await fresh.join("TEST1", "dave"))["state"]
        self.assertEqual(len(state["items"]), 1)
        self.assertEqual(state["members"], ["alice", "bob", "carol", "dave"])

    async def test_tip_tax_and_poll(self):
        client = await self.new_client()
        await self.add(client, price=10000)
        await client.request({"type": "SET_TIP_TAX", "tax_bps": 1000, "tip_bps": 1500})
        opt1 = await client.request({"type": "ADD_OPTION", "label": "Ramen"})
        opt2 = await client.request({"type": "ADD_OPTION", "label": "Sushi"})
        dup = await client.request({"type": "ADD_OPTION", "label": "ramen"})
        self.assertEqual(dup["code"], "DUPLICATE_OPTION")
        await client.request({"type": "VOTE", "option_id": opt1["option_id"]})
        await client.request({"type": "VOTE", "option_id": opt2["option_id"]})   # re-vote moves it
        room = self.ledger.rooms["TEST1"]
        state = room.snapshot()
        self.assertEqual(state["split"]["total_cents"], 12500)
        votes = {o["label"]: o["votes"] for o in state["poll"]["options"]}
        self.assertEqual(votes, {"Ramen": [], "Sushi": ["aniq"]})


if __name__ == "__main__":
    unittest.main()
