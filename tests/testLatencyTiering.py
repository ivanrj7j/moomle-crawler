from __future__ import annotations

import asyncio
import unittest
from unittest.mock import patch

from aiohttp import ClientConnectorDNSError
from aiohttp.client_reqrep import ConnectionKey

from src.context import Context
from src.crawler.requester import Requester
from src.frontier.urlFrontier import URLFrontier


class _FakeResponse:
    def __init__(self, status: int = 200, contentType: str = "text/html"):
        self.status = status
        self.headers = {"Content-Type": contentType}

    async def text(self, errors: str = "replace") -> str:
        return "<html><body>ok</body></html>"

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class TestLatencyTiering(unittest.IsolatedAsyncioTestCase):
    loop_factory = asyncio.SelectorEventLoop

    def test_classifyHostTiers(self):
        ctx = Context()
        fr = URLFrontier(
            context=ctx,
            fastLatencyMs=800.0,
            slowLatencyMs=2500.0,
            fastMinOkRate=0.80,
        )
        # Unseen host stays normal so new good hosts get discovered.
        self.assertEqual(fr.classifyHost("new.example.com"), "normal")

        # Fast and reliable host promotes to fast tier.
        ctx.hostOutcomes["fast.example.com"] = (5, 0, 0)
        ctx.hostLatencyMs["fast.example.com"] = 320.0
        self.assertEqual(fr.classifyHost("fast.example.com"), "fast")

        # Mid-latency host stays normal.
        ctx.hostOutcomes["mid.example.com"] = (5, 0, 0)
        ctx.hostLatencyMs["mid.example.com"] = 1400.0
        self.assertEqual(fr.classifyHost("mid.example.com"), "normal")

        # High-latency host demotes to slow tier.
        ctx.hostOutcomes["slow.example.com"] = (5, 0, 0)
        ctx.hostLatencyMs["slow.example.com"] = 3200.0
        self.assertEqual(fr.classifyHost("slow.example.com"), "slow")

        # Low success-rate host demotes to slow tier even if fast to fail.
        ctx.hostOutcomes["flaky.example.com"] = (1, 3, 2)
        ctx.hostLatencyMs["flaky.example.com"] = 250.0
        self.assertEqual(fr.classifyHost("flaky.example.com"), "slow")

    async def test_pushRoutesSlowHostsToLowPriorityAndFastAheadOfNormal(self):
        ctx = Context()
        fr = URLFrontier(
            context=ctx,
            fastLatencyMs=800.0,
            slowLatencyMs=2500.0,
            fastMinOkRate=0.80,
            fastBurstRatio=3,
            fastWindow=10,
        )
        ctx.hostOutcomes["fast.example.com"] = (4, 0, 0)
        ctx.hostLatencyMs["fast.example.com"] = 200.0
        ctx.hostOutcomes["slow.example.com"] = (2, 0, 0)
        ctx.hostLatencyMs["slow.example.com"] = 4000.0

        fr.push("https://slow.example.com/1")
        fr.push("https://normal.example.com/1")
        for i in range(4):
            fr.push(f"https://fast.example.com/{i}")

        self.assertEqual(len(fr.lowPriorityQueue), 1)
        self.assertEqual(fr.fastCount, 5)
        self.assertEqual(fr.demotedSlowHosts, 1)

        # Should interleave 3 fast : 1 normal, leaving slow host for last.
        popped = []
        for _ in range(6):
            url, fromPolite = await fr.popWithSource()
            self.assertFalse(fromPolite)
            popped.append(url)

        self.assertEqual(
            popped[:3],
            [
                "https://fast.example.com/0",
                "https://fast.example.com/1",
                "https://fast.example.com/2",
            ],
        )
        self.assertEqual(popped[3], "https://normal.example.com/1")
        self.assertEqual(popped[4], "https://fast.example.com/3")
        self.assertEqual(popped[5], "https://slow.example.com/1")

    async def test_slowHostBucketDemotedOnPopAndFastHostPromoted(self):
        ctx = Context()
        fr = URLFrontier(
            context=ctx,
            fastLatencyMs=800.0,
            slowLatencyMs=2500.0,
            fastMinOkRate=0.80,
            fastBurstRatio=3,
            fastWindow=10,
        )
        # Enqueue two hosts while both are still unseen (normal tier).
        fr.push("https://turns-slow.example.com/1")
        fr.push("https://turns-slow.example.com/2")
        fr.push("https://turns-fast.example.com/1")
        fr.push("https://turns-fast.example.com/2")

        # Now update stats: first becomes slow, second becomes fast.
        ctx.hostOutcomes["turns-slow.example.com"] = (1, 0, 0)
        ctx.hostLatencyMs["turns-slow.example.com"] = 5000.0
        ctx.hostOutcomes["turns-fast.example.com"] = (3, 0, 0)
        ctx.hostLatencyMs["turns-fast.example.com"] = 180.0

        # Next pop skips/demotes the slow host bucket and serves the fast host immediately.
        url, _ = await fr.popWithSource()
        self.assertEqual(url, "https://turns-fast.example.com/1")
        self.assertEqual(len(fr.lowPriorityQueue), 2)
        self.assertEqual(fr.demotedSlowHosts, 1)
        self.assertEqual(fr.fastCount, 1)

        # Second pop serves the promoted fast host remaining URL before low-priority.
        url2, _ = await fr.popWithSource()
        self.assertEqual(url2, "https://turns-fast.example.com/2")
        self.assertEqual(fr.fastCount, 0)

    async def test_requesterRecordsLatencyEwmaAndClearsOnDeadHost(self):
        ctx = Context()
        req = Requester(timeout=15, context=ctx)
        try:
            with patch.object(req.client, "get", return_value=_FakeResponse(200)):
                await req.request("https://speedy.example.com/a")
            self.assertIn("speedy.example.com", ctx.hostLatencyMs)
            first = ctx.hostLatencyMs["speedy.example.com"]
            self.assertGreaterEqual(first, 0.0)

            # Permanent NXDOMAIN clears both hostOutcomes and hostLatencyMs.
            key = ConnectionKey(
                host="speedy.example.com",
                port=443,
                is_ssl=True,
                ssl=True,
                proxy=None,
                proxy_auth=None,
                proxy_headers_hash=None,
            )
            nxErr = ClientConnectorDNSError(key, OSError("Domain name not found"))
            with patch.object(req.client, "get", side_effect=nxErr):
                await req.request("https://speedy.example.com/b")
            self.assertIn("speedy.example.com", ctx.deadHosts)
            self.assertNotIn("speedy.example.com", ctx.hostLatencyMs)
        finally:
            await req.close()


if __name__ == "__main__":
    unittest.main()
