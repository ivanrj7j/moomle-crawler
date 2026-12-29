from __future__ import annotations

import time
from pathlib import Path

import asyncpg
import duckdb
import pyarrow.parquet as pq

import src.config as config

_CREATE_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS authority_ranks (
        authority_key     TEXT PRIMARY KEY,
        rank_score        DOUBLE PRECISION NOT NULL,
        log_score         REAL NOT NULL,
        in_degree         INTEGER NOT NULL DEFAULT 0,
        out_degree        INTEGER NOT NULL DEFAULT 0,
        dofollow_in_links BIGINT NOT NULL DEFAULT 0,
        updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
    );
    CREATE INDEX IF NOT EXISTS idx_authority_ranks_score
        ON authority_ranks (rank_score DESC);
"""

_UPSERT_SQL = """
    INSERT INTO authority_ranks (
        authority_key, rank_score, log_score, in_degree, out_degree, dofollow_in_links, updated_at
    )
    SELECT
        u.authority_key, u.rank_score, u.log_score, u.in_degree, u.out_degree, u.dofollow_in_links, now()
    FROM unnest(
        $1::text[],
        $2::double precision[],
        $3::real[],
        $4::integer[],
        $5::integer[],
        $6::bigint[]
    ) AS u(authority_key, rank_score, log_score, in_degree, out_degree, dofollow_in_links)
    ON CONFLICT (authority_key) DO UPDATE
        SET rank_score = EXCLUDED.rank_score,
            log_score = EXCLUDED.log_score,
            in_degree = EXCLUDED.in_degree,
            out_degree = EXCLUDED.out_degree,
            dofollow_in_links = EXCLUDED.dofollow_in_links,
            updated_at = now()
"""


class AuthorityRankScorer:
    """Computes weighted AuthorityRank/PageRank over Parquet edge shards using DuckDB."""

    def __init__(
        self,
        edgesDir: str | Path = "data/pagerank/edges",
        outputPath: str | Path = "data/pagerank/ranks.parquet",
        damping: float = 0.85,
        maxIterations: int = 30,
        tolerance: float = 1e-6,
        nofollowWeight: float = 0.0,
        threads: int | None = None,
    ):
        """Initialize scorer parameters and Parquet input/output paths."""
        if not (0.0 < damping < 1.0):
            raise ValueError("damping must be strictly between 0 and 1")
        if maxIterations <= 0:
            raise ValueError("maxIterations must be positive")
        if nofollowWeight < 0.0:
            raise ValueError("nofollowWeight must be non-negative")

        self._edgesDir = Path(edgesDir)
        self._outputPath = Path(outputPath)
        self._damping = damping
        self._maxIterations = maxIterations
        self._tolerance = tolerance
        self._nofollowWeight = nofollowWeight
        self._threads = threads

    def _edgesGlob(self) -> str:
        """Resolve the Parquet glob pattern for edge shards."""
        if self._edgesDir.is_file() or "*" in str(self._edgesDir):
            return self._edgesDir.as_posix()
        return f"{self._edgesDir.as_posix()}/*.parquet"

    def compute(self) -> dict:
        """Run DuckDB power iteration over Parquet edge shards and write ranks.parquet."""
        t0 = time.perf_counter()
        self._outputPath.parent.mkdir(parents=True, exist_ok=True)
        tempDir = self._outputPath.parent / ".duckdb_tmp"
        tempDir.mkdir(parents=True, exist_ok=True)

        globPattern = self._edgesGlob()
        con = duckdb.connect()
        try:
            con.execute(f"SET temp_directory = '{tempDir.as_posix()}'")
            if self._threads is not None and self._threads > 0:
                con.execute(f"SET threads = {self._threads}")

            # 1. Collapse edge shards and compute sublinear dofollow-weighted edges.
            con.execute(
                f"""
                CREATE TABLE rawAgg AS
                SELECT
                    srcKey,
                    dstKey,
                    SUM(linkCount)::BIGINT AS linkCount,
                    SUM(nofollowCount)::BIGINT AS nofollowCount,
                    GREATEST(0::BIGINT, SUM(linkCount)::BIGINT - SUM(nofollowCount)::BIGINT) AS dofollowCount
                FROM read_parquet('{globPattern}')
                WHERE srcKey <> '' AND dstKey <> ''
                GROUP BY srcKey, dstKey
                """
            )
            con.execute(
                f"""
                CREATE TABLE edges AS
                SELECT
                    srcKey,
                    dstKey,
                    dofollowCount,
                    LN(1.0 + dofollowCount::DOUBLE + {self._nofollowWeight} * nofollowCount::DOUBLE) AS weight
                FROM rawAgg
                WHERE (dofollowCount::DOUBLE + {self._nofollowWeight} * nofollowCount::DOUBLE) > 0.0
                """
            )
            con.execute("DROP TABLE rawAgg")

            # 2. Map string keys to compact integer IDs for fast iterative joins.
            con.execute(
                """
                CREATE TABLE nodes AS
                SELECT
                    (ROW_NUMBER() OVER (ORDER BY authorityKey) - 1)::INTEGER AS nodeId,
                    authorityKey
                FROM (
                    SELECT srcKey AS authorityKey FROM edges
                    UNION
                    SELECT dstKey AS authorityKey FROM edges
                )
                """
            )
            nodeCount = int(con.execute("SELECT COUNT(*) FROM nodes").fetchone()[0])
            edgeCount = int(con.execute("SELECT COUNT(*) FROM edges").fetchone()[0])

            if nodeCount == 0 or edgeCount == 0:
                con.execute(
                    f"""
                    COPY (
                        SELECT
                            ''::VARCHAR AS authorityKey,
                            0.0::DOUBLE AS rankScore,
                            0.0::REAL AS logScore,
                            0::INTEGER AS inDegree,
                            0::INTEGER AS outDegree,
                            0::BIGINT AS dofollowInLinks
                        WHERE false
                    ) TO '{self._outputPath.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
                    """
                )
                return {
                    "nodes": 0,
                    "edges": 0,
                    "iterations": 0,
                    "converged": True,
                    "l1Delta": 0.0,
                    "elapsedSec": round(time.perf_counter() - t0, 3),
                    "outputPath": str(self._outputPath),
                    "top10": [],
                }

            con.execute(
                """
                CREATE TABLE edgeIds AS
                SELECT
                    s.nodeId AS srcId,
                    d.nodeId AS dstId,
                    e.dofollowCount,
                    e.weight / SUM(e.weight) OVER (PARTITION BY s.nodeId) AS share
                FROM edges e
                JOIN nodes s ON e.srcKey = s.authorityKey
                JOIN nodes d ON e.dstKey = d.authorityKey
                """
            )
            con.execute("DROP TABLE edges")

            con.execute(
                """
                CREATE TABLE outDeg AS
                SELECT srcId AS nodeId, COUNT(*)::INTEGER AS outDegree
                FROM edgeIds
                GROUP BY srcId
                """
            )
            con.execute(
                """
                CREATE TABLE inStats AS
                SELECT
                    dstId AS nodeId,
                    COUNT(*)::INTEGER AS inDegree,
                    SUM(dofollowCount)::BIGINT AS dofollowInLinks
                FROM edgeIds
                GROUP BY dstId
                """
            )
            con.execute(
                """
                CREATE TABLE dangling AS
                SELECT n.nodeId
                FROM nodes n
                LEFT JOIN outDeg o ON n.nodeId = o.nodeId
                WHERE o.nodeId IS NULL
                """
            )

            # 3. Power iteration with dangling-mass redistribution.
            initRank = 1.0 / nodeCount
            con.execute(
                f"CREATE TABLE ranks AS SELECT nodeId, {initRank}::DOUBLE AS rank FROM nodes"
            )
            damping = self._damping
            teleportBase = (1.0 - damping) / nodeCount
            iterations = 0
            l1Delta = float("inf")
            converged = False

            for iteration in range(1, self._maxIterations + 1):
                iterations = iteration
                danglingMass = float(
                    con.execute(
                        """
                        SELECT COALESCE(SUM(r.rank), 0.0)
                        FROM ranks r
                        JOIN dangling d ON r.nodeId = d.nodeId
                        """
                    ).fetchone()[0]
                )
                baseRank = teleportBase + damping * (danglingMass / nodeCount)

                con.execute(
                    f"""
                    CREATE OR REPLACE TABLE nextRanks AS
                    SELECT
                        n.nodeId,
                        ({baseRank}::DOUBLE + {damping}::DOUBLE * COALESCE(c.contrib, 0.0)) AS rank
                    FROM nodes n
                    LEFT JOIN (
                        SELECT e.dstId AS nodeId, SUM(r.rank * e.share) AS contrib
                        FROM edgeIds e
                        JOIN ranks r ON e.srcId = r.nodeId
                        GROUP BY e.dstId
                    ) c ON n.nodeId = c.nodeId
                    """
                )
                l1Delta = float(
                    con.execute(
                        """
                        SELECT SUM(ABS(nr.rank - r.rank))
                        FROM nextRanks nr
                        JOIN ranks r ON nr.nodeId = r.nodeId
                        """
                    ).fetchone()[0]
                )
                con.execute("DROP TABLE ranks")
                con.execute("ALTER TABLE nextRanks RENAME TO ranks")
                if l1Delta < self._tolerance:
                    converged = True
                    break

            # 4. Normalize a human-readable 0..10 logScore alongside raw rankScore.
            minLog, maxLog = con.execute(
                "SELECT MIN(LOG10(rank + 1e-12)), MAX(LOG10(rank + 1e-12)) FROM ranks"
            ).fetchone()
            span = max(1e-12, float(maxLog) - float(minLog))

            con.execute(
                f"""
                CREATE TABLE scores AS
                SELECT
                    n.authorityKey,
                    r.rank AS rankScore,
                    (10.0 * (LOG10(r.rank + 1e-12) - {float(minLog)}) / {span})::REAL AS logScore,
                    COALESCE(i.inDegree, 0)::INTEGER AS inDegree,
                    COALESCE(o.outDegree, 0)::INTEGER AS outDegree,
                    COALESCE(i.dofollowInLinks, 0)::BIGINT AS dofollowInLinks
                FROM nodes n
                JOIN ranks r ON n.nodeId = r.nodeId
                LEFT JOIN inStats i ON n.nodeId = i.nodeId
                LEFT JOIN outDeg o ON n.nodeId = o.nodeId
                ORDER BY r.rank DESC
                """
            )
            con.execute(
                f"COPY scores TO '{self._outputPath.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
            )
            topRows = con.execute(
                """
                SELECT authorityKey, rankScore, logScore, inDegree, outDegree
                FROM scores
                ORDER BY rankScore DESC
                LIMIT 10
                """
            ).fetchall()
            top10 = [
                {
                    "authorityKey": row[0],
                    "rankScore": round(float(row[1]), 8),
                    "logScore": round(float(row[2]), 3),
                    "inDegree": int(row[3]),
                    "outDegree": int(row[4]),
                }
                for row in topRows
            ]
        finally:
            con.close()

        return {
            "nodes": nodeCount,
            "edges": edgeCount,
            "iterations": iterations,
            "converged": converged,
            "l1Delta": round(l1Delta, 9),
            "elapsedSec": round(time.perf_counter() - t0, 3),
            "outputPath": str(self._outputPath),
            "top10": top10,
        }

    async def syncToPostgres(
        self,
        dsn: str = config.DATABASE_URL,
        batchSize: int = 5_000,
        pool: asyncpg.Pool | None = None,
        replaceStale: bool = False,
    ) -> int:
        """Upsert computed scores from ranks.parquet into PostgreSQL authority_ranks."""
        if not self._outputPath.is_file():
            raise FileNotFoundError(
                f"Scores Parquet file not found: {self._outputPath}"
            )

        ownsPool = pool is None
        activePool = (
            pool
            if pool is not None
            else await asyncpg.create_pool(dsn=dsn, min_size=1, max_size=2)
        )
        totalSynced = 0
        try:
            pf = pq.ParquetFile(self._outputPath)
            async with activePool.acquire() as conn:
                await conn.execute(_CREATE_TABLE_SQL)
                async with conn.transaction():
                    if replaceStale:
                        await conn.execute("TRUNCATE TABLE authority_ranks")
                    for batch in pf.iter_batches(batch_size=batchSize):
                        cols = batch.to_pydict()
                        keys = cols["authorityKey"]
                        if not keys:
                            continue
                        await conn.execute(
                            _UPSERT_SQL,
                            keys,
                            cols["rankScore"],
                            cols["logScore"],
                            cols["inDegree"],
                            cols["outDegree"],
                            cols["dofollowInLinks"],
                        )
                        totalSynced += len(keys)
        finally:
            if ownsPool:
                await activePool.close()
        return totalSynced
