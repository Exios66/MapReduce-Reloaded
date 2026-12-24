"""Runs a user's combiner on sorted map output before it is spilled (§4.3).

Mirrors go/internal/combine.
"""

from collections.abc import Callable, Iterable, Iterator

from mapreduce_reloaded import udfhost
from mapreduce_reloaded.api import Context, Reducer
from mapreduce_reloaded.extsort import CombineFunc, Pair, groups

# Counter names; their ratio shows how much the combiner shrank map output.
INPUT_RECORDS = "combine.input.records"
OUTPUT_RECORDS = "combine.output.records"


def func(ctx: Context, combiner: Reducer) -> CombineFunc:
    """Adapts combiner to a Sorter's combine hook.

    Each key's records are reduced by combiner, which may emit any number of
    records but only for that same key, so the output stays sorted.
    """

    def run(records: Iterator[Pair]) -> Iterator[Pair]:
        for key, values in groups(records):
            for k, v in combiner(ctx, key, values):
                if k != key:
                    raise ValueError(f"combiner emitted key {k!r} while combining {key!r}")
                yield k, v

    return _counted(ctx, run)


def hosted(ctx: Context, host: udfhost.Host) -> CombineFunc:
    """Returns a combine hook that runs the combiner of a job file in another
    language, in its host (ADR 0029)."""
    return _counted(
        ctx, lambda records: ((k, v) for _, k, v in host.call(udfhost.COMBINE, records))
    )


def _counted(ctx: Context, combine: Callable[[Iterator[Pair]], Iterator[Pair]]) -> CombineFunc:
    """Returns a hook that does what combine does, and counts the records it
    reads and yields."""

    def run(records: Iterable[Pair]) -> Iterator[Pair]:
        n_in = n_out = 0

        def counted() -> Iterator[Pair]:
            nonlocal n_in
            for record in records:
                n_in += 1
                yield record

        try:
            for pair in combine(counted()):
                n_out += 1
                yield pair
        finally:
            ctx.count(INPUT_RECORDS, n_in)
            ctx.count(OUTPUT_RECORDS, n_out)

    return run
