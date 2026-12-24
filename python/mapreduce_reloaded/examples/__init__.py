"""Example programs, runnable by name: python -m mapreduce_reloaded run --local NAME ..."""

import importlib
from functools import cache

from mapreduce_reloaded.api import Program

NAMES = ("distsort", "grep", "invertedindex", "reverselinks", "termvector", "urlfreq", "wordcount")


@cache
def programs() -> dict[str, Program]:
    """Returns every example program by name: the programs built into a worker,
    as go/examples/all."""
    return {name: importlib.import_module(f"{__name__}.{name}").program for name in NAMES}
