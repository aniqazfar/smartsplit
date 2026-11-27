# SmartSplit wire protocol

Two protocols, chosen per feature:

| Feature | Transport | Port | Why |
|---|---|---|---|
| Add / edit / delete dishes, tax and tip, lock total, poll options, votes | **TCP** | 9000 | Wrong or missing data means wrong money. Needs ordered, reliable delivery. |
| Heartbeat, "is typing", hover glow, emoji reactions, presence list | **UDP** | 9001 | Stale after a second. Retransmitting old data only adds lag. |

Browsers cannot open raw sockets, so the web client talks to the gateway over a WebSocket using the envelope
`{"proto": "tcp" | "udp", "msg": {...}}`. The gateway opens one TCP connection and one UDP socket per browser.

## TCP ledger (newline-delimited JSON)

One JSON object per line, max 64 KB per line. TCP has no message boundaries, so the server buffers input and splits on `\n`.
Every request carries `request_id` (string, 1-64 chars).

### Requests

| type | fields | notes |
|---|---|---|
| `JOIN_ROOM` | `room` (3-12 A-Z/0-9), `user` (1-20 chars) | Creates the room if needed. Reply `JOINED` with the full state, so it doubles as "catch me up" after a reconnect. |
| `ADD_ITEM` | `name`, `price_cents` (int > 0), `shared_by` (list of names) | ACK contains `item_id`. |
| `EDIT_ITEM` | `item_id` + any of `name`, `price_cents`, `shared_by` | |
| `DELETE_ITEM` | `item_id` | |
| `SET_TIP_TAX` | `tax_bps` and/or `tip_bps` (0-10000; 100 bps = 1%) | |
| `LOCK_TOTAL` | none | Freezes the bill. ACK contains `total_cents`. |
| `ADD_OPTION` | `label` | Poll option. |
| `VOTE` | `option_id` | One vote per person; voting again moves the vote. Allowed after lock. |
| `PING` | none | Reply `PONG`. |

### Replies and broadcasts

```json
{"type":"ACK","request_id":"abc","seq":17,"status":"ok","item_id":"i4"}
{"type":"ACK","request_id":"abc","seq":17,"status":"ok","item_id":"i4","duplicate":true}
{"type":"ERROR","request_id":"abc","code":"ROOM_LOCKED","message":"the total is locked; no more changes"}
{"type":"JOINED","request_id":"abc","seq":17,"state":{...}}
{"type":"STATE_UPDATE","seq":18,"state":{...}}
```

`STATE_UPDATE` carries the full room snapshot (items, members, tax/tip, per-person split, poll, lock flag) and is sent to
every connection in the room after each accepted change. Clients ignore snapshots whose `seq` is older than what they have.

### Error codes

`BAD_JSON`, `BAD_REQUEST_ID`, `BAD_FIELD`, `BAD_ROOM`, `UNKNOWN_TYPE`, `NOT_JOINED`, `ALREADY_JOINED`, `NOT_FOUND`,
`ROOM_LOCKED`, `REQUEST_ID_REUSED`, `DUPLICATE_OPTION`, `TOO_MANY_ITEMS`, `TOO_MANY_OPTIONS`, `ROOM_FULL`, `SERVER_FULL`,
`LINE_TOO_LONG`, `INTERNAL`.

### Exactly-once delivery (idempotency)

1. The client creates a random `request_id` and sends the request.
2. If no ACK arrives (timeout, dropped connection), the client reconnects, sends `JOIN_ROOM`, and **resends the same request**.
3. The server keeps `request_id -> (fingerprint, ACK)` per room.
   - Same id and same payload: replay the stored ACK with `"duplicate": true`. Nothing is applied twice.
   - Same id but different payload: `REQUEST_ID_REUSED`.
4. Result: a request is applied **at most once** (server memory) and **at least once** (client retries) = exactly once.

### Order and atomicity

Each message is handled by a function with no `await`, so on the single-threaded event loop every request is applied
atomically. `seq` is a room-wide counter incremented by each accepted change.

## UDP presence (one JSON object per datagram, max 1 KB)

Client to server (all include `room` and `user`):

```json
{"type":"HEARTBEAT","room":"K7M2QX","user":"Aniq"}
{"type":"TYPING","room":"K7M2QX","user":"Aniq"}
{"type":"PULSE","room":"K7M2QX","user":"Aniq","kind":"hover","target":"o2"}
{"type":"PULSE","room":"K7M2QX","user":"Aniq","kind":"emoji","emoji":"🔥"}
{"type":"LEAVE","room":"K7M2QX","user":"Aniq"}
```

Server to clients:

```json
{"type":"PRESENCE","room":"K7M2QX","users":["Aniq","Simran"]}
{"type":"TYPING","room":"K7M2QX","user":"Simran","kind":null,"target":null,"emoji":null}
```

- Clients send a `HEARTBEAT` every second. A user with no packet for 5 seconds is marked offline.
- The server broadcasts `PRESENCE` every second, so a lost `PRESENCE` packet is repaired by the next one.
- `TYPING` is repeated at most every 0.8 s while typing. Receivers show "is typing" for 2.5 s after the last packet,
  so no "stopped typing" message is needed (and losing one would not matter).
- Nothing is acknowledged or retransmitted. Packets from a sender are not echoed back to that sender.

## Known limitations (be upfront about these in the report)

- UDP has no authentication: anyone who knows a room code and a name could forge presence packets. Presence is cosmetic
  here, but money (TCP) is unaffected.
- No user accounts. Anyone who knows a room code can join and lock the total.
- State is in memory; restarting the ledger loses rooms. (A JSON snapshot on every change would fix this.)
- Request ids are remembered for the last 20,000 requests per room.
