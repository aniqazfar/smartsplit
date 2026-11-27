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
    """Compute who owes what, and to whom.

    Whoever added a dish is treated as the one who paid for it, so everyone else
    who shared it owes them their share. Your share of your own dish counts as 0.
    """
    food = defaultdict(int)
    food_by_payer = defaultdict(lambda: defaultdict(int))  # eater -> payer -> food cents
    for item in items:
        payer = item.get("added_by") or ""  # "" = unknown payer
        for name, cents in split_cents(item["price_cents"], item["shared_by"], item["n"]).items():
            food[name] += cents
            food_by_payer[name][payer] += cents

    subtotal = sum(item["price_cents"] for item in items)
    tax = percent_of(subtotal, tax_bps)
    tip = percent_of(subtotal, tip_bps)
    tax_share = allocate_proportional(tax, food)
    tip_share = allocate_proportional(tip, food)

    # Each person's tax and tip follow their food to whoever paid for it.
    owes = {}
    gets_back = defaultdict(int)
    for name in sorted(food):
        by_payer = food_by_payer[name]
        tax_to = allocate_proportional(tax_share[name], by_payer)
        tip_to = allocate_proportional(tip_share[name], by_payer)
        owes[name] = {}
        for payer in sorted(by_payer):
            if payer == "" or payer == name:
                continue  # their own dish: nothing to pay anyone
            amount = by_payer[payer] + tax_to[payer] + tip_to[payer]
            if amount:
                owes[name][payer] = amount
                gets_back[payer] += amount

    per_person = {}
    for name in sorted(set(food) | set(gets_back)):
        per_person[name] = {
            "items_cents": food[name],
            "tax_cents": tax_share.get(name, 0),
            "tip_cents": tip_share.get(name, 0),
            "total_cents": food[name] + tax_share.get(name, 0) + tip_share.get(name, 0),
            "owes": owes.get(name, {}),
            "owes_total_cents": sum(owes.get(name, {}).values()),
            "gets_back_cents": gets_back[name],
        }
    return {
        "subtotal_cents": subtotal,
        "tax_cents": tax,
        "tip_cents": tip,
        "total_cents": subtotal + tax + tip,
        "per_person": per_person,
    }