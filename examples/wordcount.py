"""Word count as a Python job file (ADR 0029). Submit it with

    bin/mr submit -m 8 -r 4 -wait examples/wordcount.py /data/out/wc '/data/input/corpus/*.txt'

to a cluster with workers that run Python job files, or run it on this machine
with mr run -local -python python/.venv/bin/python, the Python of make venv,
which has the package this file imports. Its output is the same as examples/wordcount.go's and the
compiled-in wordcount program's, byte for byte.
"""

from mapreduce_reloaded.api import Program, mapper, reducer


@mapper
def words(ctx, offset, line):
    """Emits each ASCII-whitespace-delimited word of the line with a 1."""
    for word in line.split():
        yield word, b"1"


@reducer
def total(ctx, word, counts):
    """Emits the sum of a word's counts."""
    yield word, b"%d" % sum(int(count) for count in counts)


# The reducer doubles as the combiner, which runs on map output (§4.3).
program = Program(mapper=words, reducer=total, combiner=total)
