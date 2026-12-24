from compression import zstd

import src.config as config


class Compressor:
    def __init__(self, content: str):
        self.content = content.encode()
        self.compression = config.COMPRESSION_LEVEL

    def compress(self):
        return zstd.compress(self.content, level=self.compression)
