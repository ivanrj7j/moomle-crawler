from __future__ import annotations

import asyncio
import time
from collections import Counter
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlparse

import psutil

from .workerMonitor import WorkerMonitor

if TYPE_CHECKING:
    from ..context import Context
    from ..workers.worker import Worker

_MB = 1024 * 1024
_KB = 1024


class ResourceMonitor:
    """Collects process, OS-thread, memory, event-loop, network, worker, and frontier snapshots."""

    def __init__(
        self,
        context: Context | None = None,
        workers: dict[str, Worker] | None = None,
        loopProbeInterval: float = 0.1,
        diskPath: str | None = None,
    ):
        """Initialize psutil handles, worker monitors, and baseline delta counters."""
        self._context = context
        self._workers: dict[str, Worker] = dict(workers) if workers else {}
        self._workerMonitors: dict[str, WorkerMonitor] = {
            name: WorkerMonitor(worker) for name, worker in self._workers.items()
        }
        self._process = psutil.Process()
        self._coreCount = psutil.cpu_count(logical=True) or 1
        self._loopProbeInterval = loopProbeInterval
        self._diskPath = diskPath or Path.cwd().anchor or str(Path.cwd())
        self._probeTask: asyncio.Task | None = None

        now = time.perf_counter()
        self._startTime = now
        self._lastTime = now
        self._lastLoopCpu = time.thread_time()
        self._lagSumMs = 0.0
        self._lagMaxMs = 0.0
        self._lagSamples = 0

        # Prime psutil percent counters so the first snapshot has real deltas.
        psutil.cpu_percent(interval=None)
        self._process.cpu_percent(interval=None)
        self._prevThreads: dict[int, tuple[float, float]] = self._sampleThreadTimes()
        netIo = psutil.net_io_counters()
        startSent = netIo.bytes_sent if netIo is not None else 0
        startRecv = netIo.bytes_recv if netIo is not None else 0
        self._startNetSent = startSent
        self._startNetRecv = startRecv
        self._prevNetSent = startSent
        self._prevNetRecv = startRecv
        try:
            diskIo = psutil.disk_io_counters()
        except (OSError, RuntimeError):
            diskIo = None
        startRead = diskIo.read_bytes if diskIo is not None else 0
        startWrite = diskIo.write_bytes if diskIo is not None else 0
        self._startDiskRead = startRead
        self._startDiskWrite = startWrite
        self._prevDiskRead = startRead
        self._prevDiskWrite = startWrite
        self._prevSlotState: dict[str, list[tuple[float, float, int, int]]] = {
            name: [
                (s.busySec, s.cpuSec, s.completed, s.errors) for s in worker.workerStats
            ]
            for name, worker in self._workers.items()
        }

    def _sampleThreadTimes(self) -> dict[int, tuple[float, float]]:
        """Return {tid: (userSec, systemSec)} for all OS threads in this process."""
        try:
            return {t.id: (t.user_time, t.system_time) for t in self._process.threads()}
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            return {}

    async def _probeEventLoop(self) -> None:
        """Continuously measure event-loop scheduling lag on a fixed sleep interval."""
        while True:
            expected = time.perf_counter() + self._loopProbeInterval
            await asyncio.sleep(self._loopProbeInterval)
            lagMs = max(0.0, (time.perf_counter() - expected) * 1000.0)
            self._lagSumMs += lagMs
            self._lagSamples += 1
            if lagMs > self._lagMaxMs:
                self._lagMaxMs = lagMs

    async def start(self) -> None:
        """Start the lightweight event-loop lag probe task."""
        if self._probeTask is None:
            self._probeTask = asyncio.create_task(self._probeEventLoop())

    async def stop(self) -> None:
        """Stop the event-loop lag probe task."""
        if self._probeTask is not None:
            self._probeTask.cancel()
            await asyncio.gather(self._probeTask, return_exceptions=True)
            self._probeTask = None

    def _getCpuInfo(self, interval: float) -> dict:
        """Return raw and normalized process CPU%, system CPU%, cumulative times, and OS threads."""
        rawPct = self._process.cpu_percent(interval=None)
        normalizedPct = rawPct / self._coreCount
        systemPct = psutil.cpu_percent(interval=None)
        cpuTimes = self._process.cpu_times()

        currentThreads = self._sampleThreadTimes()
        threads: list[dict] = []
        for tid, (userSec, systemSec) in currentThreads.items():
            prevUser, prevSys = self._prevThreads.get(tid, (userSec, systemSec))
            deltaCpu = max(0.0, (userSec - prevUser) + (systemSec - prevSys))
            cpuPct = (deltaCpu / interval) * 100.0 if interval > 0 else 0.0
            threads.append(
                {
                    "tid": tid,
                    "userSec": round(userSec, 4),
                    "systemSec": round(systemSec, 4),
                    "cpuPct": round(cpuPct, 2),
                }
            )
        self._prevThreads = currentThreads

        return {
            "processPct": round(rawPct, 2),
            "processNormalizedPct": round(normalizedPct, 2),
            "systemPct": round(systemPct, 2),
            "userSec": round(cpuTimes.user, 4),
            "systemSec": round(cpuTimes.system, 4),
            "coreCount": self._coreCount,
            "threads": threads,
        }

    def _getMemoryInfo(self) -> dict:
        """Return process RSS/VMS memory and system RAM utilization in MB and percent."""
        memInfo = self._process.memory_info()
        virtualMem = psutil.virtual_memory()
        return {
            "rssMb": round(memInfo.rss / _MB, 2),
            "vmsMb": round(memInfo.vms / _MB, 2),
            "processPct": round(self._process.memory_percent(), 2),
            "systemTotalMb": round(virtualMem.total / _MB, 2),
            "systemUsedMb": round(virtualMem.used / _MB, 2),
            "systemAvailableMb": round(virtualMem.available / _MB, 2),
            "systemPct": round(virtualMem.percent, 2),
        }

    def _getEventLoopInfo(self, interval: float) -> dict:
        """Return event-loop thread CPU% and avg/max scheduling lag since the previous snapshot."""
        nowCpu = time.thread_time()
        deltaCpu = max(0.0, nowCpu - self._lastLoopCpu)
        self._lastLoopCpu = nowCpu
        cpuPct = (deltaCpu / interval) * 100.0 if interval > 0 else 0.0

        lagAvgMs = self._lagSumMs / self._lagSamples if self._lagSamples > 0 else 0.0
        lagMaxMs = self._lagMaxMs
        self._lagSumMs = 0.0
        self._lagMaxMs = 0.0
        self._lagSamples = 0

        return {
            "cpuPct": round(cpuPct, 2),
            "lagAvgMs": round(lagAvgMs, 2),
            "lagMaxMs": round(lagMaxMs, 2),
        }

    def _getNetworkInfo(self, interval: float) -> dict:
        """Return process inet socket counts and system-wide NIC byte totals and rates."""
        try:
            conns = self._process.net_connections(kind="inet")
            statusCounts = dict(Counter(c.status for c in conns))
            openConnections = len(conns)
        except (psutil.NoSuchProcess, psutil.AccessDenied, OSError, RuntimeError):
            statusCounts = {}
            openConnections = 0

        try:
            netIo = psutil.net_io_counters()
        except (OSError, RuntimeError):
            netIo = None
        bytesSent = netIo.bytes_sent if netIo is not None else 0
        bytesRecv = netIo.bytes_recv if netIo is not None else 0
        sendRateKbps = (
            max(0, bytesSent - self._prevNetSent) / _KB / interval
            if interval > 0
            else 0.0
        )
        recvRateKbps = (
            max(0, bytesRecv - self._prevNetRecv) / _KB / interval
            if interval > 0
            else 0.0
        )
        self._prevNetSent = bytesSent
        self._prevNetRecv = bytesRecv

        return {
            "openConnections": openConnections,
            "connectionsByStatus": statusCounts,
            "bytesSent": max(0, bytesSent - self._startNetSent),
            "bytesRecv": max(0, bytesRecv - self._startNetRecv),
            "sendRateKbps": round(sendRateKbps, 2),
            "recvRateKbps": round(recvRateKbps, 2),
        }

    def _getDiskInfo(self, interval: float) -> dict:
        """Return disk space usage for diskPath and system-wide disk read/write rates."""
        gb = 1024 * 1024 * 1024
        try:
            usage = psutil.disk_usage(self._diskPath)
            totalGb = usage.total / gb
            usedGb = usage.used / gb
            freeGb = usage.free / gb
            usedPct = usage.percent
        except (OSError, RuntimeError):
            totalGb = 0.0
            usedGb = 0.0
            freeGb = 0.0
            usedPct = 0.0

        try:
            diskIo = psutil.disk_io_counters()
        except (OSError, RuntimeError):
            diskIo = None
        bytesRead = diskIo.read_bytes if diskIo is not None else 0
        bytesWritten = diskIo.write_bytes if diskIo is not None else 0
        readRateMbps = (
            max(0, bytesRead - self._prevDiskRead) / _MB / interval
            if interval > 0
            else 0.0
        )
        writeRateMbps = (
            max(0, bytesWritten - self._prevDiskWrite) / _MB / interval
            if interval > 0
            else 0.0
        )
        self._prevDiskRead = bytesRead
        self._prevDiskWrite = bytesWritten

        return {
            "path": self._diskPath,
            "totalGb": round(totalGb, 2),
            "usedGb": round(usedGb, 2),
            "freeGb": round(freeGb, 2),
            "usedPct": round(usedPct, 1),
            "bytesRead": max(0, bytesRead - self._startDiskRead),
            "bytesWritten": max(0, bytesWritten - self._startDiskWrite),
            "readRateMbps": round(readRateMbps, 2),
            "writeRateMbps": round(writeRateMbps, 2),
        }

    def _getWorkerPoolInfo(
        self,
        name: str,
        worker: Worker,
        interval: float,
        now: float,
    ) -> dict:
        """Return pool utilization, oldest in-flight item, and per-slot metrics for worker."""
        prevSlots = self._prevSlotState.get(
            name, [(0.0, 0.0, 0, 0) for _ in worker.workerStats]
        )
        newPrevSlots: list[tuple[float, float, int, int]] = []
        slots: list[dict] = []

        busyCount = 0
        totalBusyDelta = 0.0
        totalCpuDelta = 0.0
        totalFinishedDelta = 0
        oldest: dict | None = None

        for idx, stat in enumerate(worker.workerStats):
            prevBusy, prevCpu, prevComp, prevErr = prevSlots[idx]
            inFlightSec = (
                max(0.0, now - stat.startedAt)
                if stat.busy and stat.startedAt is not None
                else 0.0
            )
            # Include in-flight elapsed time so long requests spread across ticks
            # instead of dumping all busySec into the tick where they finish (>100%).
            cumulativeBusy = stat.busySec + inFlightSec
            busyDelta = min(interval, max(0.0, cumulativeBusy - prevBusy))
            cpuDelta = max(0.0, stat.cpuSec - prevCpu)
            finishedDelta = max(
                0, (stat.completed - prevComp) + (stat.errors - prevErr)
            )
            if stat.busy:
                busyCount += 1
                if oldest is None or inFlightSec > oldest["elapsedSec"]:
                    url = stat.currentUrl or ""
                    oldest = {
                        "workerID": stat.workerID,
                        "elapsedSec": round(inFlightSec, 2),
                        "url": url,
                        "host": urlparse(url).netloc.lower() if url else "",
                    }

            totalBusyDelta += busyDelta
            totalCpuDelta += cpuDelta
            totalFinishedDelta += finishedDelta

            slotUtilPct = (busyDelta / interval) * 100.0 if interval > 0 else 0.0
            slotCpuPct = (cpuDelta / interval) * 100.0 if interval > 0 else 0.0
            slots.append(
                {
                    "workerID": stat.workerID,
                    "busy": stat.busy,
                    "currentUrl": stat.currentUrl,
                    "inFlightSec": round(inFlightSec, 2),
                    "completed": stat.completed,
                    "errors": stat.errors,
                    "busySec": round(stat.busySec, 4),
                    "utilPct": round(slotUtilPct, 2),
                    "cpuSec": round(stat.cpuSec, 4),
                    "cpuPct": round(slotCpuPct, 2),
                }
            )
            newPrevSlots.append(
                (cumulativeBusy, stat.cpuSec, stat.completed, stat.errors)
            )

        self._prevSlotState[name] = newPrevSlots
        concurrency = len(worker.workerStats)
        monitor = self._workerMonitors[name]
        poolUtilPct = (
            (totalBusyDelta / (interval * concurrency)) * 100.0
            if interval > 0 and concurrency > 0
            else 0.0
        )
        poolCpuPct = (totalCpuDelta / interval) * 100.0 if interval > 0 else 0.0
        avgTaskMs = (
            (totalBusyDelta / totalFinishedDelta) * 1000.0
            if totalFinishedDelta > 0
            else 0.0
        )

        return {
            "concurrency": concurrency,
            "busyCount": busyCount,
            "idleCount": concurrency - busyCount,
            "inQueue": monitor.queueSize(),
            "outQueue": worker.outQueue.qsize(),
            "completed": worker.completed,
            "completedRate": round(monitor.completionRate(), 2),
            "utilPct": round(poolUtilPct, 2),
            "cpuPct": round(poolCpuPct, 2),
            "avgTaskMs": round(avgTaskMs, 2),
            "oldestInFlight": oldest,
            "slots": slots,
        }

    def _getFrontierInfo(self) -> dict | None:
        """Return queue counts, host counts, 429/dead counts, and seen size from context.frontier."""
        if self._context is None or self._context.frontier is None:
            return None
        frontier = self._context.frontier
        politeFront = sum(len(q) for q in frontier.politeFrontier.front)
        politeBack = sum(len(q) for q in frontier.politeFrontier.back)
        return {
            "fastUrls": frontier.fastCount,
            "fastHosts": frontier.fastHostCount,
            "lowUrls": len(frontier.lowPriorityQueue),
            "politeFront": politeFront,
            "politeBack": politeBack,
            "politeTotal": politeFront + politeBack,
            "politeHosts": len(frontier.politeFrontier.hostMap),
            "politeCap": frontier.politeFrontier.b,
            "rateLimitedHosts": len(self._context.rateLimitedHosts),
            "deadHosts": len(self._context.deadHosts),
            "seenUrls": len(frontier.seen),
        }

    def snapshot(self) -> dict:
        """Return a complete resource, worker-slot, and frontier snapshot without printing."""
        now = time.perf_counter()
        interval = max(0.0, now - self._lastTime)
        elapsed = max(0.0, now - self._startTime)
        self._lastTime = now

        return {
            "elapsedSec": round(elapsed, 2),
            "intervalSec": round(interval, 2),
            "cpu": self._getCpuInfo(interval),
            "memory": self._getMemoryInfo(),
            "eventLoop": self._getEventLoopInfo(interval),
            "network": self._getNetworkInfo(interval),
            "disk": self._getDiskInfo(interval),
            "workers": {
                name: self._getWorkerPoolInfo(name, worker, interval, now)
                for name, worker in self._workers.items()
            },
            "frontier": self._getFrontierInfo(),
        }
