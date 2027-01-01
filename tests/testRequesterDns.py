from __future__ import annotations

import asyncio
import unittest
from unittest.mock import MagicMock, patch

from aiohttp import AsyncResolver, ClientConnectorDNSError
from aiohttp.client_reqrep import ConnectionKey

from src.context import Context
from src.crawler.requester import Requester


def _makeDnsError(host: str, message: str) -> ClientConnectorDNSError:
    key = ConnectionKey(
        host=host,
        port=443,
        is_ssl=True,
        ssl=True,
        proxy=None,
        proxy_auth=None,
        proxy_headers_hash=None,
    )
    return ClientConnectorDNSError(key, OSError(message))


class TestRequesterAsyncDns(unittest.IsolatedAsyncioTestCase):
    loop_factory = asyncio.SelectorEventLoop

    async def test_usesAsyncResolverAndBoundedTimeouts(self):
        req = Requester(timeout=15, connectorLimit=200)
        try:
            self.assertIsInstance(req.client.connector._resolver, AsyncResolver)
            t = req.client.timeout
            self.assertEqual(t.total, 15)
            self.assertEqual(t.connect, 5.0)
            self.assertEqual(t.sock_connect, 5.0)
            self.assertEqual(t.sock_read, 10.0)
        finally:
            await req.close()

    async def test_nxdomainImmediatelyMarksHostDead(self):
        ctx = Context()
        req = Requester(timeout=15, context=ctx)
        try:
            err = _makeDnsError("missing.example.invalid", "Domain name not found")
            with patch.object(req.client, "get", side_effect=err):
                res = await req.request("https://missing.example.invalid/page")
            self.assertIsNone(res)
            self.assertIn("missing.example.invalid", ctx.deadHosts)
        finally:
            await req.close()

    async def test_transientDnsErrorDoesNotImmediatelyKillHost(self):
        ctx = Context()
        ctx.logger = MagicMock()
        req = Requester(timeout=15, context=ctx)
        try:
            err = _makeDnsError(
                "slowdns.example.org", "Timeout while contacting DNS servers"
            )
            with patch.object(req.client, "get", side_effect=err):
                # Override logger.log with AsyncMock equivalent
                async def noop(*_args, **_kwargs):
                    return None

                ctx.logger.log = noop
                res = await req.request("https://slowdns.example.org/page")
            self.assertIsNone(res)
            self.assertNotIn("slowdns.example.org", ctx.deadHosts)
            self.assertIn("slowdns.example.org", ctx.hostOutcomes)
            ok, fail, streak = ctx.hostOutcomes["slowdns.example.org"]
            self.assertEqual((ok, fail, streak), (0, 1, 1))
        finally:
            await req.close()


if __name__ == "__main__":
    unittest.main()
