import asyncio
import time
from itertools import cycle

from src.workers import Monitor, ParserWorker, RequesterWorker


async def simulateFrontier(
    requestWorker: RequesterWorker,
    urls: list[str],
    total: int,
    delay: float = 0.0,
) -> None:
    """Simulate a high-throughput frontier feeding URLs into RequesterWorker."""
    start = time.perf_counter()
    urlStream = cycle(urls)

    for _ in range(total):
        await requestWorker.putURL(next(urlStream))
        if delay > 0:
            await asyncio.sleep(delay)

    elapsed = time.perf_counter() - start
    rate = total / elapsed if elapsed > 0 else float("inf")
    print(f"Enqueued {total} URLs in {elapsed:.4f}s ({rate:,.0f} URLs/sec)")


async def main():
    urls = [
        "https://en.wikipedia.org/wiki/Ariana_Grande",
        "https://en.wikipedia.org/wiki/Ariana_Grande_discography",
        "https://en.wikipedia.org/wiki/List_of_songs_recorded_by_Ariana_Grande",
        "https://en.wikipedia.org/wiki/List_of_awards_and_nominations_received_by_Ariana_Grande",
        "https://en.wikipedia.org/wiki/Yours_Truly_(Ariana_Grande_album)",
        "https://en.wikipedia.org/wiki/My_Everything_(Ariana_Grande_album)",
        "https://en.wikipedia.org/wiki/Dangerous_Woman",
        "https://en.wikipedia.org/wiki/Sweetener_(album)",
        "https://en.wikipedia.org/wiki/Thank_U,_Next",
        "https://en.wikipedia.org/wiki/Positions_(album)",
        "https://en.wikipedia.org/wiki/Eternal_Sunshine_(album)",
        "https://en.wikipedia.org/wiki/Problem_(song)",
        "https://en.wikipedia.org/wiki/Break_Free_(song)",
        "https://en.wikipedia.org/wiki/Into_You_(Ariana_Grande_song)",
        "https://en.wikipedia.org/wiki/Side_to_Side",
        "https://en.wikipedia.org/wiki/No_Tears_Left_to_Cry",
        "https://en.wikipedia.org/wiki/Thank_U,_Next_(song)",
        "https://en.wikipedia.org/wiki/7_Rings",
        "https://en.wikipedia.org/wiki/Santa_Tell_Me",
        "https://en.wikipedia.org/wiki/Bang_Bang_(Jessie_J,_Ariana_Grande_and_Nicki_Minaj_song)",
        "https://en.wikipedia.org/wiki/God_Is_a_Woman",
        "https://en.wikipedia.org/wiki/Breathin",
        "https://en.wikipedia.org/wiki/Rain_on_Me_(Lady_Gaga_and_Ariana_Grande_song)",
        "https://en.wikipedia.org/wiki/We_Can%27t_Be_Friends_(Wait_for_Your_Love)",
        "https://en.wikipedia.org/wiki/Yes,_And%3F",
        "https://en.wikipedia.org/wiki/Victorious",
        "https://en.wikipedia.org/wiki/Sam_%26_Cat",
        "https://en.wikipedia.org/wiki/Wicked_(2024_film)",
        "https://en.wikipedia.org/wiki/Sweetener_World_Tour",
        "https://en.wikipedia.org/wiki/Dangerous_Woman_Tour",
        "https://en.wikipedia.org/wiki/One_Love_Manchester",
        "https://en.wikipedia.org/wiki/R.E.M._Beauty",
        "https://www.arianagrande.com",
        "https://www.britannica.com/biography/Ariana-Grande",
        "https://musicbrainz.org/artist/f8e4fad4-3a1d-46d0-998d-d135606cf7d5",
        "https://www.discogs.com/artist/3310737-Ariana-Grande",
        "https://www.allmusic.com/artist/ariana-grande-mn0003023223",
        "https://www.wikidata.org/wiki/Q151892",
        "https://www.last.fm/music/Ariana+Grande",
        "https://www.rottentomatoes.com/celebrity/ariana_grande",
        "https://www.grammy.com/artists/ariana-grande",
        "https://www.billboard.com/artist/ariana-grande/",
    ]

    totalRequests = len(urls)
    enqueueDelay = 0.01

    parserWorker = ParserWorker(10)
    requestWorker = RequesterWorker(10, parserWorker)
    parserMonitor = Monitor(parserWorker)
    requestMonitor = Monitor(requestWorker)

    startTime = time.perf_counter()
    requestDone = startTime
    parserDone = startTime
    try:
        await parserWorker.start()
        await requestWorker.start()

        await simulateFrontier(
            requestWorker,
            urls,
            total=totalRequests,
            delay=enqueueDelay,
        )
    finally:
        await requestWorker.stop()
        requestDone = time.perf_counter()
        requestRate = requestMonitor.completionRate()

        await parserWorker.stop()
        parserDone = time.perf_counter()
        parserRate = parserMonitor.completionRate()

    requestElapsed = requestDone - startTime
    parserTail = parserDone - requestDone
    overallElapsed = parserDone - startTime

    items = list(parserWorker.outQueue._queue)
    totalCompressed = sum(len(compressed) for compressed, _ in items)
    totalLinks = sum(len(extracted) for _, extracted in items)
    pagesPerSec = len(items) / overallElapsed if overallElapsed > 0 else 0.0

    print(
        f"Requester: {requestWorker.completed}/{totalRequests} done in "
        f"{requestElapsed:.2f}s ({requestRate:.2f} req/s)"
    )
    print(
        f"Parser:    {parserWorker.completed}/{requestWorker.completed} done | "
        f"total wall: {overallElapsed:.2f}s | tail after requester: {parserTail:.2f}s "
        f"({parserRate:.2f} pages/s)"
    )
    print(
        f"Overall:   {len(items)}/{totalRequests} parsed in {overallElapsed:.2f}s "
        f"({pagesPerSec:.2f} pages/sec) | "
        f"compressed: {totalCompressed / 1024:.1f} KB | "
        f"extracted links: {totalLinks:,}"
    )


if __name__ == "__main__":
    asyncio.run(main())
