from __future__ import annotations

import ast
import tempfile
import unittest
from pathlib import Path

from src.models import ExtractedPage, OutboundLink, PageMetadata
from src.pagerank.edgeBuilder import EdgeBuilder
from src.workers.worker import WorkerStat


class TestRegressionFixes(unittest.TestCase):
    def test_edgeBuilder_initializesSkippedEmpty(self):
        with tempfile.TemporaryDirectory() as tmp:
            eb = EdgeBuilder(outputDir=tmp, flushEdgeThreshold=10)
            self.assertEqual(eb.skippedEmpty, 0)
            page = ExtractedPage(
                url="https://example.com/a",
                metadata=PageMetadata(title="A"),
                outboundLinks=[
                    OutboundLink(url="https://other.org/x", isInternal=False),
                    OutboundLink(url="https://example.com/b", isInternal=True),
                ],
            )
            eb.addPage(page)
            eb.close()
            st = eb.stats()
            self.assertEqual(st["pagesProcessed"], 1)
            self.assertEqual(st["edgesWritten"], 1)
            self.assertEqual(st["skippedSelf"], 1)
            self.assertEqual(st["skippedEmpty"], 0)

    def test_main_usesWorkerStatBusyAttribute(self):
        stat = WorkerStat(workerID=0)
        self.assertTrue(hasattr(stat, "busy"))
        self.assertFalse(hasattr(stat, "isBusy"))
        mainSrc = Path("main.py").read_text(encoding="utf-8")
        self.assertNotIn(".isBusy", mainSrc)

    def test_no_unnecessary_function_local_imports(self):
        checks = [
            "src/workers/documentTokenizer.py",
            "src/workers/postgres.py",
            "src/indexing/urlRules.py",
        ]
        found: list[str] = []
        for rel in checks:
            tree = ast.parse(Path(rel).read_text(encoding="utf-8"), filename=rel)
            for node in ast.walk(tree):
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    for sub in ast.walk(node):
                        if isinstance(sub, (ast.Import, ast.ImportFrom)):
                            found.append(f"{rel}:{sub.lineno}")
        self.assertEqual(found, [], f"Function-local imports found: {found}")


if __name__ == "__main__":
    unittest.main()
