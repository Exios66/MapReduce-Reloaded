"""Loads Python job files (ADR 0029): one module that defines a Program named
program, as the example programs do, so that workers run new code without a
rebuild. Go job files (ADR 0015) are go/internal/jobfile's.

A job file may import what its worker's Python has installed. It is not
sandboxed: it can do whatever the worker's user can (ADR 0018).
"""

import hashlib
import sys
import types
from functools import lru_cache

from mapreduce_reloaded.api import Mapper, Program, Reducer

# The largest job file accepted, in bytes, as go/internal/jobfile.MaxSize.
MAX_SIZE = 1 << 20


# Sized as Go's cache, so that a long-lived worker running many different job
# files does not grow without limit.
@lru_cache(maxsize=16)
def load(source: str) -> Program:
    """Runs source as a module and returns its program, reusing the module
    while it is among the 16 most recently used. Raises ValueError if it is
    too big, raises anything, or defines no valid program."""
    data = source.encode(errors="surrogatepass")
    if len(data) > MAX_SIZE:
        raise ValueError(f"job file: it is {len(data)} bytes; the limit is 1 MiB")
    # Under its own name in sys.modules, where dataclasses and pickle look.
    module = types.ModuleType(f"mapreduce_job_{hashlib.sha256(data).hexdigest()[:16]}")
    sys.modules[module.__name__] = module
    try:
        exec(compile(source, "job.py", "exec"), module.__dict__)
        program = _program(module)
    except BaseException as e:  # it may raise anything, even SystemExit
        del sys.modules[module.__name__]
        if isinstance(e, KeyboardInterrupt):
            raise
        why = str(e) if isinstance(e, _NoProgram) else f"{type(e).__name__}: {e}"
        raise ValueError(f"job file: {why}") from e
    return program


class _NoProgram(ValueError):
    pass


def _program(module: types.ModuleType) -> Program:
    program = getattr(module, "program", None)
    if program is None:
        raise _NoProgram("it has no program")
    if not isinstance(program, Program):
        raise _NoProgram(f"program is a {type(program).__name__}, not a Program")
    if not isinstance(program.mapper, Mapper):
        raise _NoProgram("mapper must be a @mapper")
    if not isinstance(program.reducer, Reducer):
        raise _NoProgram("reducer must be a @reducer")
    if program.combiner is not None and not isinstance(program.combiner, Reducer):
        raise _NoProgram("combiner must be a @combiner")
    return program
