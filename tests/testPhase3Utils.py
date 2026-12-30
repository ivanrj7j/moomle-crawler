from __future__ import annotations

import asyncio
import hashlib
import signal
import unittest
from pathlib import Path
from unittest.mock import patch

from src.parser.urlParser import URLParser
from src.runtime import (
    drainQueueNowait,
    formatBytes,
    installSigintHandler,
    relayQueue,
)
from src.urlUtils import (
    extractRawHost,
    groupHost,
    hashKey16,
    stripFragment,
    stripHostPort,
)


class TestUrlUtils(unittest.TestCase):
    def test_stripHostPort_handlesIpv6AndIpv4(self):
        self.assertEqual(stripHostPort("Example.COM:8080"), "example.com")
        self.assertEqual(stripHostPort("127.0.0.1:443"), "127.0.0.1")
        self.assertEqual(stripHostPort("[::1]:8080"), "::1")
        self.assertEqual(stripHostPort("::1"), "::1")
        self.assertEqual(stripHostPort("[2001:db8::1]"), "2001:db8::1")
        self.assertEqual(stripHostPort("sub.example.com."), "sub.example.com")

    def test_extractRawHost(self):
        self.assertEqual(
            extractRawHost("https://Example.COM:8443/path?a=1"), "example.com"
        )
        self.assertEqual(extractRawHost("http://[::1]:8000/foo"), "::1")
        self.assertEqual(extractRawHost("https://example.com?next=/foo"), "example.com")
        self.assertEqual(extractRawHost("not-a-url"), "")

    def test_groupHost(self):
        self.assertEqual(groupHost("[::1]:8080"), "::1")
        self.assertEqual(groupHost("a.b.example.co.uk:443"), "example.co.uk")
        self.assertEqual(groupHost("www.github.com"), "github.com")

    def test_stripFragment(self):
        self.assertEqual(
            stripFragment("https://example.com/a?b=1#top"), "https://example.com/a?b=1"
        )
        self.assertEqual(
            stripFragment("https://example.com/a"), "https://example.com/a"
        )

    def test_hashKey16(self):
        expected = hashlib.blake2b(b"https://example.com/", digest_size=16).digest()
        self.assertEqual(hashKey16("https://example.com/"), expected)
        self.assertEqual(len(hashKey16("abc")), 16)

    def test_hostUtils_movedOutOfFrontier(self):
        self.assertFalse(Path("src/frontier/hostUtils.py").exists())


class TestUrlParserFastReject(unittest.TestCase):
    def test_fastRejectsNonHttpSchemesWithoutUrlparse(self):
        parser = URLParser()
        with patch(
            "src.parser.urlParser.urlparse",
            side_effect=AssertionError("should not call urlparse"),
        ):
            self.assertIsNone(
                parser.parse("https://example.com/", "mailto:test@example.com")
            )
            self.assertIsNone(
                parser.parse("https://example.com/", "javascript:void(0)")
            )
            self.assertIsNone(parser.parse("https://example.com/", "tel:+15551234567"))
            self.assertIsNone(
                parser.parse("https://example.com/", "data:text/plain,hi")
            )


class TestRuntimeHelpers(unittest.IsolatedAsyncioTestCase):
    async def test_installSigintHandler_stopThenRaise(self):
        loop = asyncio.get_running_loop()
        stopEvent = asyncio.Event()
        forced: list[bool] = []
        prev = signal.getsignal(signal.SIGINT)
        try:
            saved = installSigintHandler(
                loop,
                stopEvent,
                stopMessage="",
                onForce=lambda: forced.append(True),
            )
            handler = signal.getsignal(signal.SIGINT)
            handler(signal.SIGINT, None)
            await asyncio.sleep(0)
            self.assertTrue(stopEvent.is_set())
            self.assertEqual(forced, [])

            with self.assertRaises(KeyboardInterrupt):
                handler(signal.SIGINT, None)
            self.assertEqual(forced, [True])
        finally:
            signal.signal(signal.SIGINT, saved if "saved" in locals() else prev)

    async def test_drainQueueNowait(self):
        q: asyncio.Queue[int] = asyncio.Queue()
        await q.put(1)
        await q.put(2)
        dropped = drainQueueNowait(q)
        self.assertEqual(dropped, 2)
        self.assertTrue(q.empty())
        await asyncio.wait_for(q.join(), timeout=0.5)

    def test_formatBytes(self):
        self.assertEqual(formatBytes(0), "0 B")
        self.assertEqual(formatBytes(1024), "1.0 KB")
        self.assertEqual(formatBytes(5 * 1024 * 1024), "5.0 MB")

    async def test_relayQueue_taskDoneAfterSendAndDrainsOnCancel(self):
        src: asyncio.Queue[str] = asyncio.Queue()
        received: list[str] = []
        entered = asyncio.Event()
        release = asyncio.Event()

        async def send(item: str) -> None:
            entered.set()
            await release.wait()
            received.append(item)

        await src.put("a")
        await src.put("b")
        task = asyncio.create_task(relayQueue(src, send, drainOnCancel=True))
        await asyncio.wait_for(entered.wait(), timeout=1.0)
        self.assertEqual(src._unfinished_tasks, 2)
        release.set()
        await asyncio.wait_for(src.join(), timeout=1.0)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        self.assertEqual(received, ["a", "b"])


if __name__ == "__main__":
    unittest.main()
