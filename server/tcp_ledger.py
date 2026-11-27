"""SmartSplit TCP ledger server.

Every change to money (items, tax/tip, lock) goes through here over TCP.

Wire format: newline-delimited JSON. TCP is a byte stream with no message
boundaries, so we frame messages with "\n" and buffer reads (StreamReader.readline).

Exactly-once semantics:
  * TCP gives ordered, reliable delivery *within one connection*.
  * A client that reconnects and resends could still create duplicates, so every
    request carries a `request_id`. The server remembers the reply for each
    id and replays it instead of applying the change twice (idempotency).
  * dispatch() has no `await`, so every message is applied atomically on the
    event loop - no locks needed and no interleaving between two clients.
"""
import asyncio
import json
import logging
import re
from collections import OrderedDict

from . import config
from .splitting import compute_split

log = logging.getLogger("ledger")

MAX_LINE = 64 * 1024
MAX_PROCESSED = 20_000       # remembered request_ids per room
MAX_ROOMS = 1000
MAX_ITEMS = 500
MAX_MEMBERS = 30
MAX_OPTIONS = 12
MAX_PRICE_CENTS = 100_000_000

ROOM_RE = re.compile(r"^[A-Z0-9]{3,12}$")
NAME_RE = re.compile(r"^[^\x00-\x1f]{1,20}$")


class ProtocolError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.message = message


# ---------------------------------------------------------------- validation
def need_str(msg, key, max_len, min_len=1):
    value = msg.get(key)
    if not isinstance(value, str):
        raise ProtocolError("BAD_FIELD", f"'{key}' must be a string")
    value = value.strip()
    if not (min_len <= len(value) <= max_len):
        raise ProtocolError("BAD_FIELD", f"'{key}' must be {min_len}-{max_len} characters")
    return value


def need_int(msg, key, lo, hi):
    value = msg.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ProtocolError("BAD_FIELD", f"'{key}' must be an integer")
    if not (lo <= value <= hi):
        raise ProtocolError("BAD_FIELD", f"'{key}' must be between {lo} and {hi}")
    return value


def need_sharers(msg):
    value = msg.get("shared_by")
    if not isinstance(value, list) or not (1 <= len(value) <= MAX_MEMBERS):
        raise ProtocolError("BAD_FIELD", "'shared_by' must be a list of 1-30 names")
    names = set()
    for name in value:
        if not isinstance(name, str) or not NAME_RE.match(name.strip()):
            raise ProtocolError("BAD_FIELD", "'shared_by' contains an invalid name")
        names.add(name.strip())
    return sorted(names)


def error(request_id, code, message):
    return {"type": "ERROR", "request_id": request_id, "code": code, "message": message}


# ---------------------------------------------------------------- state
class Room:
    def __init__(self, code):
        self.code = code
        self.seq = 0                    # increments on every accepted change
        self.items = OrderedDict()      # item_id -> item dict
        self.item_counter = 0
        self.tax_bps = 0
        self.tip_bps = 0
        self.locked = False
        self.members = []
        self.options = OrderedDict()    # option_id -> label
        self.option_counter = 0
        self.votes = {}                 # user -> option_id
        self.processed = OrderedDict()  # request_id -> (fingerprint, ack)
        self.clients = set()

    def snapshot(self):
        items = list(self.items.values())
        return {
            "room": self.code,
            "seq": self.seq,
            "locked": self.locked,
            "members": list(self.members),
            "items": [dict(item) for item in items],
            "tax_bps": self.tax_bps,
            "tip_bps": self.tip_bps,
            "split": compute_split(items, self.tax_bps, self.tip_bps),
            "poll": {
                "options": [
                    {
                        "id": oid,
                        "label": label,
                        "votes": sorted(u for u, o in self.votes.items() if o == oid),
                    }
                    for oid, label in self.options.items()
                ]
            },
        }

    def broadcast(self, msg, skip=None):
        for client in list(self.clients):
            if client is not skip:
                client.send(msg)


class Client:
    def __init__(self, writer):
        self.writer = writer
        self.user = None
        self.room = None

    def send(self, msg):
        if self.writer.is_closing():
            return
        self.writer.write((json.dumps(msg, separators=(",", ":")) + "\n").encode())


# ---------------------------------------------------------------- server
class LedgerServer:
    # Changes that must be refused once the total is locked.
    FROZEN_AFTER_LOCK = {"ADD_ITEM", "EDIT_ITEM", "DELETE_ITEM", "SET_TIP_TAX", "LOCK_TOTAL"}

    def __init__(self):
        self.rooms = {}
        self.handlers = {
            "ADD_ITEM": self.add_item,
            "EDIT_ITEM": self.edit_item,
            "DELETE_ITEM": self.delete_item,
            "SET_TIP_TAX": self.set_tip_tax,
            "LOCK_TOTAL": self.lock_total,
            "ADD_OPTION": self.add_option,
            "VOTE": self.vote,
        }

    # ---- connection loop
    async def handle_conn(self, reader, writer):
        client = Client(writer)
        peer = writer.get_extra_info("peername")
        log.info("connected %s", peer)
        try:
            while True:
                try:
                    line = await reader.readline()
                except ValueError:  # line longer than the stream limit
                    client.send(error(None, "LINE_TOO_LONG", "message exceeds 64 KB"))
                    break
                if not line or not line.endswith(b"\n"):
                    break  # EOF (a half-received final line is discarded)
                self.process_line(client, line)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            if client.room in self.rooms:
                self.rooms[client.room].clients.discard(client)
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            log.info("disconnected %s", peer)

    def process_line(self, client, line):
        try:
            msg = json.loads(line)
        except ValueError:
            client.send(error(None, "BAD_JSON", "message is not valid JSON"))
            return
        if not isinstance(msg, dict):
            client.send(error(None, "BAD_JSON", "message must be a JSON object"))
            return
        request_id = msg.get("request_id")
        if not isinstance(request_id, str) or not (1 <= len(request_id) <= 64):
            client.send(error(None, "BAD_REQUEST_ID", "request_id must be a string of 1-64 chars"))
            return
        try:
            self.dispatch(client, msg, request_id)
        except ProtocolError as exc:
            client.send(error(request_id, exc.code, exc.message))
        except Exception:  # never let one bad message kill the connection
            log.exception("internal error")
            client.send(error(request_id, "INTERNAL", "internal server error"))

    # ---- dispatch (synchronous on purpose: each message is atomic)
    def dispatch(self, client, msg, request_id):
        mtype = msg.get("type")
        if mtype == "PING":
            client.send({"type": "PONG", "request_id": request_id})
            return
        if mtype == "JOIN_ROOM":
            self.join(client, msg, request_id)
            return
        if client.room is None:
            raise ProtocolError("NOT_JOINED", "send JOIN_ROOM first")
        handler = self.handlers.get(mtype)
        if handler is None:
            raise ProtocolError("UNKNOWN_TYPE", f"unknown message type {mtype!r}")
        room = self.rooms[client.room]

        # 1. Idempotency: a repeated request_id gets the original reply back.
        fingerprint = json.dumps(msg, sort_keys=True)
        previous = room.processed.get(request_id)
        if previous is not None:
            if previous[0] != fingerprint:
                raise ProtocolError("REQUEST_ID_REUSED", "request_id was used for a different request")
            replay = dict(previous[1])
            replay["duplicate"] = True
            client.send(replay)
            return

        # 2. A locked room refuses further changes to the bill.
        if room.locked and mtype in self.FROZEN_AFTER_LOCK:
            raise ProtocolError("ROOM_LOCKED", "the total is locked; no more changes")

        # 3. Validate + apply (handlers validate everything before mutating).
        extra = handler(room, client, msg) or {}
        room.seq += 1
        ack = {"type": "ACK", "request_id": request_id, "seq": room.seq, "status": "ok", **extra}
        room.processed[request_id] = (fingerprint, ack)
        while len(room.processed) > MAX_PROCESSED:
            room.processed.popitem(last=False)

        client.send(ack)
        room.broadcast({"type": "STATE_UPDATE", "seq": room.seq, "state": room.snapshot()})

    # ---- JOIN_ROOM (naturally idempotent; also doubles as "catch me up")
    def join(self, client, msg, request_id):
        code = need_str(msg, "room", 12, 3).upper()
        if not ROOM_RE.match(code):
            raise ProtocolError("BAD_ROOM", "room code must be 3-12 letters/digits")
        user = need_str(msg, "user", 20)
        if not NAME_RE.match(user):
            raise ProtocolError("BAD_FIELD", "invalid user name")
        if client.room is not None and (client.room != code or client.user != user):
            raise ProtocolError("ALREADY_JOINED", "this connection already joined a room")
        if code not in self.rooms:
            if len(self.rooms) >= MAX_ROOMS:
                raise ProtocolError("SERVER_FULL", "too many rooms")
            self.rooms[code] = Room(code)
        room = self.rooms[code]
        new_member = user not in room.members
        if new_member and len(room.members) >= MAX_MEMBERS:
            raise ProtocolError("ROOM_FULL", "room is full")

        client.room, client.user = code, user
        room.clients.add(client)
        if new_member:
            room.members.append(user)
            room.seq += 1
        client.send({"type": "JOINED", "request_id": request_id, "seq": room.seq,
                     "state": room.snapshot()})
        if new_member:
            room.broadcast({"type": "STATE_UPDATE", "seq": room.seq, "state": room.snapshot()},
                           skip=client)

    # ---- handlers
    def add_item(self, room, client, msg):
        name = need_str(msg, "name", 60)
        price = need_int(msg, "price_cents", 1, MAX_PRICE_CENTS)
        sharers = need_sharers(msg)
        if len(room.items) >= MAX_ITEMS:
            raise ProtocolError("TOO_MANY_ITEMS", "item limit reached")
        room.item_counter += 1
        item_id = f"i{room.item_counter}"
        room.items[item_id] = {
            "id": item_id, "n": room.item_counter, "name": name,
            "price_cents": price, "shared_by": sharers, "added_by": client.user,
        }
        return {"item_id": item_id}

    def edit_item(self, room, client, msg):
        item_id = need_str(msg, "item_id", 20)
        item = room.items.get(item_id)
        if item is None:
            raise ProtocolError("NOT_FOUND", "no such item")
        changes = {}
        if "name" in msg:
            changes["name"] = need_str(msg, "name", 60)
        if "price_cents" in msg:
            changes["price_cents"] = need_int(msg, "price_cents", 1, MAX_PRICE_CENTS)
        if "shared_by" in msg:
            changes["shared_by"] = need_sharers(msg)
        if not changes:
            raise ProtocolError("BAD_FIELD", "nothing to change")
        item.update(changes)
        return {"item_id": item_id}

    def delete_item(self, room, client, msg):
        item_id = need_str(msg, "item_id", 20)
        if item_id not in room.items:
            raise ProtocolError("NOT_FOUND", "no such item")
        del room.items[item_id]
        return {"item_id": item_id}

    def set_tip_tax(self, room, client, msg):
        changes = {}
        if "tax_bps" in msg:
            changes["tax_bps"] = need_int(msg, "tax_bps", 0, 10_000)
        if "tip_bps" in msg:
            changes["tip_bps"] = need_int(msg, "tip_bps", 0, 10_000)
        if not changes:
            raise ProtocolError("BAD_FIELD", "send tax_bps and/or tip_bps")
        if "tax_bps" in changes:
            room.tax_bps = changes["tax_bps"]
        if "tip_bps" in changes:
            room.tip_bps = changes["tip_bps"]

    def lock_total(self, room, client, msg):
        room.locked = True
        return {"total_cents": compute_split(list(room.items.values()),
                                             room.tax_bps, room.tip_bps)["total_cents"]}

    def add_option(self, room, client, msg):
        label = need_str(msg, "label", 40)
        if len(room.options) >= MAX_OPTIONS:
            raise ProtocolError("TOO_MANY_OPTIONS", "poll option limit reached")
        if label.lower() in (existing.lower() for existing in room.options.values()):
            raise ProtocolError("DUPLICATE_OPTION", "that option already exists")
        room.option_counter += 1
        option_id = f"o{room.option_counter}"
        room.options[option_id] = label
        return {"option_id": option_id}

    def vote(self, room, client, msg):
        option_id = need_str(msg, "option_id", 20)
        if option_id not in room.options:
            raise ProtocolError("NOT_FOUND", "no such option")
        room.votes[client.user] = option_id  # one vote per person; re-voting moves it


# ---------------------------------------------------------------- entry points
async def start_server(host=config.HOST, port=config.TCP_PORT):
    ledger = LedgerServer()
    server = await asyncio.start_server(ledger.handle_conn, host, port, limit=MAX_LINE)
    return ledger, server


async def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    _, server = await start_server()
    addrs = ", ".join(str(s.getsockname()) for s in server.sockets)
    log.info("TCP ledger listening on %s", addrs)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
