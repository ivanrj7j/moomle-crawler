from src.crawler import Requester
from src.parser import Parser

import asyncio

async def main():
    url = "https://en.wikipedia.org/wiki/Ariana_Grande"

    requester = Requester()
    content = await requester.request(url)
    if content is None:
        print("Content failed!")
        return

    parser = Parser(content, url)
    compressed, urls = parser.parse()

    await requester.close()


    for url, path in urls:
        print(url)

    print("Raw length:", len(content.encode()))
    print("Compressed size:", len(compressed))
    print("Compression:", round(100* len(compressed) / len(content.encode())))

if __name__ == "__main__":
    asyncio.run(main())
