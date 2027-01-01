from __future__ import annotations

import unittest
from unittest.mock import AsyncMock, MagicMock

from src.workers.kafka import _CLAIM_URLS_SQL, KafkaWorker


class _FakeConnCtx:
    def __init__(self, conn):
        self._conn = conn

    async def __aenter__(self):
        return self._conn

    async def __aexit__(self, *_exc):
        return False


class _FakePool:
    def __init__(self, conn):
        self._conn = conn

    def acquire(self):
        return _FakeConnCtx(self._conn)


class TestKafkaPerHostCap(unittest.IsolatedAsyncioTestCase):
    def test_claimSqlContainsPerHostCapAndSafePriorityDemotion(self):
        self.assertIn("rn <= $3::int", _CLAIM_URLS_SQL)
        self.assertIn("r.rn > $3::int", _CLAIM_URLS_SQL)
        self.assertIn("u.priority < 10", _CLAIM_URLS_SQL)
        self.assertIn("LEAST(u.priority + 1, 10)", _CLAIM_URLS_SQL)

    async def test_claimRowsPassesMaxPerHostAndPreservesRoundRobinOrder(self):
        conn = MagicMock()
        conn.fetch = AsyncMock(
            return_value=[
                {
                    "url_hash": b"\x02",
                    "url": "https://a.com/2",
                    "host": "a.com",
                    "rn": 2,
                },
                {
                    "url_hash": b"\x01",
                    "url": "https://a.com/1",
                    "host": "a.com",
                    "rn": 1,
                },
                {
                    "url_hash": b"\x03",
                    "url": "https://b.com/1",
                    "host": "b.com",
                    "rn": 1,
                },
            ]
        )
        worker = KafkaWorker(mode="urls", pool=_FakePool(conn), maxPerHost=3)
        rows = await worker._claimRows(100)
        args = conn.fetch.await_args.args
        self.assertEqual(args[0], _CLAIM_URLS_SQL)
        self.assertEqual(args[1], 100)
        self.assertEqual(args[3], 3)
        self.assertEqual([r["rn"] for r in rows], [1, 1, 2])

    async def test_claimRowsNoneOrZeroDisablesPerHostCap(self):
        conn = MagicMock()
        conn.fetch = AsyncMock(return_value=[])
        for raw in (None, 0):
            worker = KafkaWorker(mode="urls", pool=_FakePool(conn), maxPerHost=raw)
            await worker._claimRows(100)
            self.assertIsNone(conn.fetch.await_args.args[3])

    def test_negativeMaxPerHostRaises(self):
        with self.assertRaises(ValueError):
            KafkaWorker(mode="urls", maxPerHost=-1)


if __name__ == "__main__":
    unittest.main()
