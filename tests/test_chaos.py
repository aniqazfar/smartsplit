import unittest

from tests.chaos_test import run


class ChaosTest(unittest.IsolatedAsyncioTestCase):
    async def test_no_lost_or_duplicated_items_under_disconnects(self):
        await run(clients=5, per_client=40, chaos=0.2, seed=11)


if __name__ == "__main__":
    unittest.main()
