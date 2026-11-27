import random
import unittest

from server.splitting import allocate_proportional, compute_split, split_cents


def item(n, price, sharers):
    return {"n": n, "price_cents": price, "shared_by": sharers}


class SplitCentsTests(unittest.TestCase):
    def test_even(self):
        self.assertEqual(split_cents(300, ["a", "b", "c"]), {"a": 100, "b": 100, "c": 100})

    def test_remainder_distributed_exactly(self):
        shares = split_cents(100, ["a", "b", "c"])
        self.assertEqual(sum(shares.values()), 100)
        self.assertEqual(sorted(shares.values()), [33, 33, 34])

    def test_offset_rotates_extra_cent(self):
        first = split_cents(100, ["a", "b", "c"], offset=0)
        second = split_cents(100, ["a", "b", "c"], offset=1)
        self.assertNotEqual(first, second)

    def test_deterministic(self):
        self.assertEqual(split_cents(101, ["c", "a", "b"], 5), split_cents(101, ["a", "b", "c"], 5))

    def test_price_smaller_than_sharers(self):
        shares = split_cents(2, ["a", "b", "c"])
        self.assertEqual(sum(shares.values()), 2)


class AllocateTests(unittest.TestCase):
    def test_sums_to_total(self):
        out = allocate_proportional(100, {"a": 1, "b": 1, "c": 1})
        self.assertEqual(sum(out.values()), 100)

    def test_zero_weights(self):
        self.assertEqual(allocate_proportional(50, {"a": 0}), {"a": 0})


class ComputeSplitTests(unittest.TestCase):
    def test_simple_bill(self):
        items = [item(1, 2400, ["aniq", "simran"]), item(2, 900, ["aniq"])]
        result = compute_split(items, tax_bps=1000, tip_bps=1500)
        self.assertEqual(result["subtotal_cents"], 3300)
        self.assertEqual(result["tax_cents"], 330)
        self.assertEqual(result["tip_cents"], 495)
        self.assertEqual(result["total_cents"], 4125)
        self.assertEqual(result["per_person"]["aniq"]["items_cents"], 2100)
        self.assertEqual(result["per_person"]["simran"]["items_cents"], 1200)

    def test_empty(self):
        result = compute_split([], 1000, 1000)
        self.assertEqual(result["total_cents"], 0)
        self.assertEqual(result["per_person"], {})

    def test_shares_always_sum_to_total_fuzz(self):
        rng = random.Random(42)
        people = ["a", "b", "c", "d", "e", "f", "g"]
        for _ in range(500):
            items = [item(n, rng.randint(1, 20_000), rng.sample(people, rng.randint(1, len(people))))
                     for n in range(1, rng.randint(1, 15))]
            result = compute_split(items, rng.randint(0, 2500), rng.randint(0, 3000))
            total = sum(p["total_cents"] for p in result["per_person"].values())
            self.assertEqual(total, result["total_cents"])
            self.assertEqual(result["total_cents"],
                             result["subtotal_cents"] + result["tax_cents"] + result["tip_cents"])


if __name__ == "__main__":
    unittest.main()
