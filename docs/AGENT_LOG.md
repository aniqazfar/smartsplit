# Agentic AI development log

Keep this honest and specific. Graders (and future you) want to see what the agent did, what you decided,
and what you personally verified. Add one entry per work session.

| Date | Task given to the agent | What it produced | What I changed or fixed | What I verified myself |
|------|-------------------------|------------------|--------------------------|------------------------|
| YYYY-MM-DD | Design the TCP/UDP split and write PROTOCOL.md | Draft protocol with request_id idempotency | | Re-read each message type, checked it against the feature list |
| YYYY-MM-DD | Implement `tcp_ledger.py` | | | Ran the chaos test, read through `dispatch()` line by line |
| YYYY-MM-DD | Implement `udp_presence.py` | | | Captured packets in Wireshark, confirmed no handshake |
| YYYY-MM-DD | Build the web UI | | | Opened it on two devices and tried to break it |

## Bugs I caught (agent or my own)

1. *(example)* Describe the bug, how you noticed it, and the fix.

## What I can explain without looking at the code

- Why the ledger uses TCP and presence uses UDP.
- Why `request_id` is needed even though TCP is reliable.
- Why `dispatch()` has no `await`.
- How leftover cents are distributed so shares always sum to the total.
- What happens when 30% of UDP packets are dropped.
