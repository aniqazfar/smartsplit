"""Chaos test: prove "zero lost or duplicated transactions" under connection failures.

5 clients fire hundreds of ADD_ITEM requests at the same time. After each send,
with some probability the connection is killed *before* the reply is read (so the
client does not know whether the server applied the request). The client then
reconnects and resends the SAME request_id until it gets an ACK. Some requests are
also deliberately sent twice. At the end every item must exist exactly once and
the money must add up to the cent.

Run:   python -m tests.chaos_test                       (starts its own server)
       python -m tests.chaos_test --host 127.0.0.1 --port 9000
"""
import argparse
import asyncio
import random
import sys
import uuid

from server.tcp_ledger import start_server
from tests.ledger_client import LedgerClient

ROOM = "CHAOS1"


async def worker(index, host, port, per_client, chaos, rng, stats):
    user = f"user{index}"
    people = [f"user{i}" for i in range(5)]
    client = LedgerClient(host, port)
    expected = {}    # request_id -> price

    async def reconnect():
        client.abort()
        stats["reconnects"] += 1
        await client.connect()
        await client.join(ROOM, user)

    await client.connect()
    await client.join(ROOM, user)
    for n in range(per_client):
        rid = uuid.uuid4().hex
        price = rng.randint(1, 5000)
        msg = {"type": "ADD_ITEM", "request_id": rid, "name": f"{user}-{n}-{rid[:8]}",
               "price_cents": price, "shared_by": rng.sample(people, rng.randint(1, 5))}
        expected[rid] = price
        while True:
            try:
                await client.send(msg)
                if rng.random() < chaos:            # die before reading the reply
                    stats["killed"] += 1
                    await reconnect()
                    continue                        # resend the SAME request_id
                if rng.random() < 0.05:             # sloppy client: sends twice
                    await client.send(msg)
                reply = await client.wait_reply(rid, timeout=3)
                if reply.get("duplicate"):
                    stats["duplicates_caught"] += 1
                if reply["type"] != "ACK":
                    raise AssertionError(f"unexpected reply {reply}")
                break
            except (ConnectionError, asyncio.TimeoutError, OSError):
                await reconnect()
    await client.close()
    return expected


async def run(host=None, port=None, clients=5, per_client=60, chaos=0.15, seed=7):
    server = None
    if host is None:
        _, server = await start_server("127.0.0.1", 0)
        host, port = "127.0.0.1", server.sockets[0].getsockname()[1]
    rng = random.Random(seed)
    stats = {"reconnects": 0, "killed": 0, "duplicates_caught": 0}

    results = await asyncio.gather(*[
        worker(i, host, port, per_client, chaos, random.Random(rng.random()), stats)
        for i in range(clients)])
    expected = {}
    for part in results:
        expected.update(part)

    observer = LedgerClient(host, port)
    await observer.connect()
    state = (await observer.join(ROOM, "observer"))["state"]
    await observer.close()
    if server:
        server.close()
        await server.wait_closed()

    items = state["items"]
    names = [item["name"] for item in items]
    got_total = sum(item["price_cents"] for item in items)
    want_total = sum(expected.values())
    per_person = sum(p["total_cents"] for p in state["split"]["per_person"].values())

    print(f"requests sent (unique)   : {len(expected)}")
    print(f"connections killed       : {stats['killed']}  (reconnects: {stats['reconnects']})")
    print(f"duplicates blocked       : {stats['duplicates_caught']}")
    print(f"items on server          : {len(items)}")
    print(f"expected total (cents)   : {want_total}")
    print(f"ledger total (cents)     : {got_total}")
    print(f"per-person sum (cents)   : {per_person}")

    assert len(items) == len(expected), "lost or duplicated items!"
    assert len(set(names)) == len(names), "duplicate item names!"
    assert got_total == want_total, "money does not add up!"
    assert per_person == state["split"]["total_cents"] == want_total, "split does not add up!"
    print("PASS: zero lost, zero duplicated, totals exact")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--clients", type=int, default=5)
    parser.add_argument("--per-client", type=int, default=60)
    parser.add_argument("--chaos", type=float, default=0.15)
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()
    try:
        asyncio.run(run(args.host, args.port, args.clients, args.per_client, args.chaos, args.seed))
    except AssertionError as exc:
        print("FAIL:", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
