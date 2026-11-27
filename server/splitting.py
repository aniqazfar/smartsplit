"""Money math. Everything is integer cents - never floats.

Guarantee: the per-person totals always add up to the grand total, exactly.
"""
from collections import defaultdict


def split_cents(amount, sharers, offset=0):
    """Split `amount` cents between `sharers`.

    Leftover cents go to specific people deterministically. `offset` rotates who
    gets them, so one person is not always charged the extra cent.
    """
    names = sorted(set(sharers))
    n = len(names)
    base, remainder = divmod(amount, n)
    shares = {name: base for name in names}
    for k in range(remainder):
        shares[names[(offset + k) % n]] += 1
    return shares


def allocate_proportional(total, weights):
    """Share `total` cents in proportion to `weights` (largest-remainder method).

    Returns a dict with the same keys as `weights` whose values sum to `total`.
    """
    weight_sum = sum(weights.values())
    if weight_sum == 0 or total == 0:
        return {name: 0 for name in weights}
    out, remainders = {}, []
    for name in sorted(weights):
        quotient, rem = divmod(total * weights[name], weight_sum)
        out[name] = quotient
        remainders.append((-rem, name))  # biggest remainder first, ties by name
    leftover = total - sum(out.values())
    remainders.sort()
    for i in range(leftover):
        out[remainders[i][1]] += 1
    return out


def percent_of(cents, bps):
    """`bps` basis points (1% = 100 bps) of `cents`, rounded half up."""
    return (cents * bps + 5000) // 10000


def compute_split(items, tax_bps=0, tip_bps=0):
    """Compute who owes what.

    items: list of dicts with `n` (int), `price_cents`, `shared_by` (list of names)
    Returns subtotal/tax/tip/total plus a per_person breakdown.
    """
    food = defaultdict(int)
    for item in items:
        for name, cents in split_cents(item["price_cents"], item["shared_by"], item["n"]).items():
            food[name] += cents

    subtotal = sum(item["price_cents"] for item in items)
    tax = percent_of(subtotal, tax_bps)
    tip = percent_of(subtotal, tip_bps)
    tax_share = allocate_proportional(tax, food)
    tip_share = allocate_proportional(tip, food)

    per_person = {}
    for name in sorted(food):
        per_person[name] = {
            "items_cents": food[name],
            "tax_cents": tax_share[name],
            "tip_cents": tip_share[name],
            "total_cents": food[name] + tax_share[name] + tip_share[name],
        }
    return {
        "subtotal_cents": subtotal,
        "tax_cents": tax,
        "tip_cents": tip,
        "total_cents": subtotal + tax + tip,
        "per_person": per_person,
    }
