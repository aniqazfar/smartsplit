# SmartSplit: instructions for the AI agent

## Goal
Group bill-splitting and live poll app that demonstrates **TCP vs UDP** in a real application
(university networking assignment). Correctness and being able to *explain* every line matter more than features.

## Architecture (do not change without asking)
```
Browser <--WebSocket--> gateway.py --TCP 9000--> tcp_ledger.py   (money, polls: must never be lost or duplicated)
                              \------UDP 9001--> udp_presence.py (presence, typing, pulses: may be lost)
```
- `server/splitting.py`   pure money maths, integer cents only
- `server/tcp_ledger.py`  authoritative state per room, idempotent requests, lock
- `server/udp_presence.py` heartbeats, typing, hover/emoji pulses, offline detection
- `server/gateway.py`     WebSocket <-> TCP/UDP bridge and static file server
- `client/`               plain HTML/CSS/JS, no build step

## Rules
1. **All money is integer cents.** Never use floats for money, in Python or JavaScript.
2. **Every TCP message has a `request_id`.** The server must replay the original ACK for a repeated id and never apply a change twice.
3. TCP is a stream: newline-delimited JSON, buffered reads. Never assume one `recv` equals one message.
4. `dispatch()` in the ledger must stay synchronous (no `await`) so each message is atomic.
5. Anything sent over UDP must be safe to lose. If losing it would corrupt money or votes, it belongs on TCP.
6. After `LOCK_TOTAL`, every bill-changing request is rejected with `ROOM_LOCKED` (old request_ids still replay).
7. Validate all input on the server. Never trust the client or the gateway.
8. Python 3.11+, standard library plus `aiohttp` only. No new dependencies without asking.
9. Every behaviour change needs a test. Run `python -m unittest discover -s tests -t .` before finishing.
10. Update `docs/PROTOCOL.md` whenever a message changes, and add an entry to `docs/AGENT_LOG.md`.

## Commands
- Run everything: `python run_all.py`  (UI at http://localhost:8080)
- Tests: `python -m unittest discover -s tests -t . -v`
- Chaos test: `python -m tests.chaos_test`
