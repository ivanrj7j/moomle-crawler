from selectolax.lexbor import LexborHTMLParser

from .compressor import Compressor
from .urlExtractor import URLExtractor


class Parser:
    def __init__(self, content: str, url: str):
        """Build the Lexbor DOM parser, compressor, and URL extractor for a fetched page."""
        self.content = content
        self.url = url

        self.parser = LexborHTMLParser(content)

        self.compressor = Compressor(content)
        self.extractor = URLExtractor(self.parser, url)

    def parse(self):
        """Compress the page HTML and return (compressed_bytes, extracted_links)."""
        compressed = self.compressor.compress()
        extracted = tuple(self.extractor.extract())

        return compressed, extracted
