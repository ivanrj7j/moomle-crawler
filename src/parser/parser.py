from selectolax.lexbor import LexborHTMLParser

from .compressor import Compressor
from .urlExtractor import URLExtractor


class Parser:
    def __init__(self, content: str, url: str):
        self.content = content
        self.url = url

        self.parser = LexborHTMLParser(content)

        self.compressor = Compressor(content)
        self.extractor = URLExtractor(self.parser, url)

    def parse(self):
        compressed = self.compressor.compress()
        extracted = tuple(self.extractor.extract())

        return compressed, extracted
