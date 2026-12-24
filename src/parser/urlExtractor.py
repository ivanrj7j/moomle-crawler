from selectolax.lexbor import LexborHTMLParser

from .urlParser import URLParser


class URLExtractor:
    def __init__(self, parser: LexborHTMLParser, url: str):
        """Store the parsed HTML DOM and page URL for resolving outbound links."""
        self.parser = parser
        self.urlParser = URLParser()
        self.url = url

    def extract(self):
        """Yield (resolved_url, anchor_text) pairs for each valid anchor tag on the page."""
        anchors = self.parser.css("a")
        for anchor in anchors:
            url = anchor.attributes.get("href")
            text = anchor.text().strip()

            url = self.urlParser.parse(self.url, url)
            if url is not None:
                yield url, text
