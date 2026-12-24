"""The "kv" format: MRKV files, mirroring go/internal/formats/kvformat.go.

Blocks cannot be located without reading the file from the start, so each
file is one split.
"""

import os
from collections.abc import Callable, Iterator

from mapreduce_reloaded.formats import kv
from mapreduce_reloaded.formats.text import Pair, Split


class KV:
    """The format, whose output is compressed with codec (kv.CODEC_...)."""

    def __init__(self, codec: int = kv.CODEC_NONE):
        self._codec = codec

    def splits(self, path: str, split_size: int) -> list[Split]:
        size = os.path.getsize(path)
        return [Split(path, 0, size)] if size else []

    def read(self, split: Split, moved: Callable[[int], object] | None = None) -> Iterator[Pair]:
        """Yields the file's records. It never calls moved: a block's records
        have no offsets of their own in the file."""
        if split.start:
            raise ValueError("kv files cannot be split")
        with open(split.path, "rb") as f:
            yield from kv.read(f)

    def create(self, path: str) -> "KVWriter":
        return KVWriter(path, self._codec)


class KVWriter(kv.Writer):
    """A kv.Writer that owns its file."""

    def __init__(self, path: str, codec: int = kv.CODEC_NONE):
        super().__init__(open(path, "wb"), codec=codec)  # closed by close()

    def close(self) -> None:
        super().close()
        self._f.close()

    def __exit__(self, exc_type, exc, tb) -> None:
        super().__exit__(exc_type, exc, tb)
        self._f.close()  # also on error, leaving the file without a footer
