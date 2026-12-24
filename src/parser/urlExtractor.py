from selectolax.lexbor import LexborHTMLParser

from .urlParser import URLParser


class URLExtractor:
    def __init__(self, parser: LexborHTMLParser, url: str):
        self.parser = parser
        self.urlParser = URLParser()
        self.url = url

    def extract(self):
        anchors = self.parser.css("a")
        for anchor in anchors:
            url = anchor.attributes.get("href")
            text = anchor.text().strip()

            url = self.urlParser.parse(self.url, url)
            if url is not None:
                yield url, text
