from __future__ import annotations

import inspect
import unittest
from pathlib import Path

import src.config as config
import src.exceptions as exceptionsPkg
from src.frontier.mercatorFrontier import MercatorFrontier
from src.frontier.urlFrontier import URLFrontier
from src.monitors.kafkaMonitor import KafkaMonitor
from src.pagerank.authorityRankScorer import AuthorityRankScorer
from src.pagerank.edgeBuilder import EdgeBuilder
from src.parser.urlParser import URLParser
from src.tui.tabs.resourceTab import ResourceTab


class TestPhase5Cleanup(unittest.TestCase):
    def test_kafkaMonitor_noPhantomParsedDocumentsTopic(self):
        monitor = KafkaMonitor()
        self.assertNotIn("parsed-documents", monitor._defaultTopics)

    def test_pagerank_defaultsUseConfigPaths(self):
        ebSig = inspect.signature(EdgeBuilder.__init__)
        arSig = inspect.signature(AuthorityRankScorer.__init__)
        self.assertEqual(
            ebSig.parameters["outputDir"].default, config.PAGERANK_EDGES_DIR
        )
        self.assertEqual(
            arSig.parameters["edgesDir"].default, config.PAGERANK_EDGES_DIR
        )
        self.assertEqual(
            arSig.parameters["outputPath"].default, config.PAGERANK_RANKS_PATH
        )

    def test_authorityRankScorer_escapesSqlPaths(self):
        scorer = AuthorityRankScorer()
        self.assertEqual(scorer._escapeSqlPath("C:/it's/dir"), "C:/it''s/dir")

    def test_deadSymbolsRemoved(self):
        self.assertFalse(hasattr(exceptionsPkg, "AlreadyStopped"))
        self.assertFalse(hasattr(URLFrontier, "_seenKey"))
        self.assertFalse(hasattr(MercatorFrontier, "hostCount"))
        self.assertFalse(hasattr(URLParser, "_isRelative"))

    def test_resourceTab_emptyDbFieldsLabelWidth(self):
        tab = ResourceTab(dbFields=())
        self.assertEqual(tab._totalLabel(), "TOTAL")

    def test_staleDocstringsUpdated(self):
        ibText = Path("src/indexing/indexBuilder.py").read_text(encoding="utf-8")
        segText = Path("src/indexing/segmentIO.py").read_text(encoding="utf-8")
        self.assertNotIn("terms.fst", ibText)
        self.assertNotIn("SIMD-BP128", ibText)
        self.assertNotIn("atomically by convention", segText)


if __name__ == "__main__":
    unittest.main()
