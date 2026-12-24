from compression import zstd

import src.config as config


class Compressor:
    def __init__(self, content: str):
        """Encode HTML content as UTF-8 bytes and load the configured zstd level."""
        self.content = content.encode()
        self.compression = config.COMPRESSION_LEVEL

    def compress(self):
        """Compress the encoded HTML bytes using zstd and return the compressed payload."""
        return zstd.compress(self.content, level=self.compression)
