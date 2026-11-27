# SmartSplit

**Split the bill to the cent. Settle where to eat. Everyone sees it live.**

SmartSplit is a group app for shared meals: add dishes, choose who shared what, add tax and tip, vote on where to eat,
and lock the final total, while everyone sees who is online, who is typing, and who is hovering over which option.

It is built to show **why TCP and UDP both exist**, using each where it fits:

| Feature | Protocol | Why |
|---|---|---|
| Dishes, tax/tip, lock total, poll options and votes | **TCP** | Money must never be lost, duplicated or reordered |
| Heartbeat, "is typing", hover glow, emoji reactions, presence | **UDP** | Stale after a second, so a dropped packet is fine and a retransmit would only add lag |

> `[ screenshot or demo GIF goes here: docs/demo.gif ]`

## Architecture

```mermaid
flowchart LR
  B1[Browser A] <-->|WebSocket| G[Gateway<br/>:8080]
  B2[Browser B] <-->|WebSocket| G
  G <-->|TCP :9000<br/>newline-delimited JSON| L[Ledger server<br/>reliable, idempotent]
  G <-->|UDP :9001<br/>fire-and-forget| P[Presence server<br/>heartbeats, typing, pulses]
```

Browsers cannot open raw TCP or UDP sockets, so the gateway opens one TCP connection and one UDP socket per browser
and relays messages. The ledger and presence servers speak raw TCP and UDP.

## Quick start

```bash
git clone https://github.com/<your-username>/smartsplit.git
cd smartsplit
python -m venv .venv && source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python run_all.py
```

Open <http://localhost:8080>, start a room, then open the invite link in a second browser window (or on your phone via
`http://<your-LAN-IP>:8080`).

Or with Docker: `docker compose up --build`

Run each server separately if you want to watch its logs:

```bash
python -m server.tcp_ledger      # TCP 9000
python -m server.udp_presence    # UDP 9001
python -m server.gateway         # HTTP + WebSocket 8080
```

## How "zero lost or duplicated transactions" works

TCP guarantees ordered, reliable delivery **inside one connection**, but not across reconnects: if a connection dies after
the server applied a request but before the client saw the reply, the client cannot know, and a naive retry would add the
dish twice.

1. Every request has a random `request_id`.
2. The client resends the **same** `request_id` until it is ACKed (even over a new connection).
3. The ledger stores the reply for each `request_id` and replays it for repeats instead of applying the change again.
4. Each message is applied atomically (no `await` inside `dispatch`), so concurrent clients cannot interleave.

The **Protocol inspector** panel in the UI shows every message tagged TCP or UDP with its ACK, `seq` and round-trip time.
Requests that had to be re-sent are marked `RETRY` or `RESEND`, and replays the server refused to apply twice are marked `DUPLICATE`.

## Tests

```bash
python -m unittest discover -s tests -t . -v      # 29 tests
python -m tests.chaos_test                        # 5 clients, 300 adds, random disconnects
```

| Test | What it proves |
|---|---|
| `test_splitting` | Shares always sum to the total, to the cent (500 random bills) |
| `test_ledger` | Same `request_id` sent 5 times adds one dish; edits after lock are rejected; messages split or merged across TCP reads still parse; bad input is refused |
| `chaos_test` / `test_chaos` | Clients kill their own connections mid-request and retry. Result: no lost items, no duplicates, exact totals |
| `test_presence` | Typing/pulses are relayed; silent users go offline; with **30% UDP packet loss** presence still converges |
| `test_gateway` | Two simulated browsers drive both protocols end to end |

Try the UDP loss yourself: `UDP_DROP_RATE=0.3 python run_all.py` and notice the app still works (typing indicators flicker,
money is unaffected).

## Capturing evidence with Wireshark

Capture on the loopback interface (`lo` on Linux, `Loopback: lo0` on macOS, Npcap Loopback Adapter on Windows).

| Goal | Display filter |
|---|---|
| TCP three-way handshake (SYN, SYN-ACK, ACK) | `tcp.port == 9000 && tcp.flags.syn == 1` |
| Ledger traffic with ACKs | `tcp.port == 9000` (right-click a packet, Follow, TCP Stream) |
| UDP datagrams, no handshake | `udp.port == 9001` |
| Compare | Note that UDP shows no SYN, no ACK, no retransmission |

Screenshots for the report go in `docs/`.

## Project layout

```
server/
  splitting.py       integer-cent split maths
  tcp_ledger.py      TCP server: rooms, idempotency, lock, polls
  udp_presence.py    UDP server: heartbeat, typing, pulses
  gateway.py         WebSocket bridge + static files
client/              index.html, style.css, app.js (no build step)
tests/               unit, protocol, chaos, UDP-loss and end-to-end tests
docs/PROTOCOL.md     the wire protocol
docs/AGENT_LOG.md    how Agentic AI was used
CLAUDE.md            standing instructions for the AI coding agent
```

## How Agentic AI was used

The project was built with an AI coding agent working from `CLAUDE.md` (architecture and rules) and checked by a test suite.
`docs/AGENT_LOG.md` records each task given to the agent, what it produced, and what I changed or verified myself.

## Limitations

No accounts or authentication (anyone with the room code can join), UDP packets are unauthenticated, and state lives in memory.
See `docs/PROTOCOL.md` for details and ideas for next steps (persistence, receipt photo scanning, catch-up from `seq N`).

## License

MIT
