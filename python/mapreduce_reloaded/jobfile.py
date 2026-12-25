"""Loads Python job files (ADR 0029): one module that defines a Program named
program, as the example programs do, so that workers run new code without a
rebuild. Go job files (ADR 0015) are go/internal/jobfile's.

A job file may import what its worker's Python has installed. It is not
sandboxed: it can do whatever the worker's user can (ADR 0018).
"""

import hashlib
import sys
import threading
import types
from collections import OrderedDict

from mapreduce_reloaded.api import Mapper, Program, Reducer

# The largest job file accepted, in bytes, as go/internal/jobfile.MaxSize.
MAX_SIZE = 1 << 20


# How many job files stay loaded, as in Go's cache, so that a long-lived worker
# running many different ones does not grow without limit.
CACHED = 16

# The programs loaded, by module name, the most recently used last.
_loaded: OrderedDict[str, Program] = OrderedDict()
_lock = threading.Lock()


def load(source: str) -> Program:
    """Runs source as a module and returns its program, reusing the module
    while it is among the CACHED most recently used. Raises ValueError if it
    is too big, raises anything, or defines no valid program."""
    data = source.encode(errors="surrogatepass")
    if len(data) > MAX_SIZE:
        raise ValueError(f"job file: it is {len(data)} bytes; the limit is 1 MiB")
    name = f"mapreduce_job_{hashlib.sha256(data).hexdigest()}"
    with _lock:
        if name in _loaded:
            _loaded.move_to_end(name)
            return _loaded[name]
    program = _run(source, name)
    with _lock:
        _loaded[name] = program
        _loaded.move_to_end(name)
        while len(_loaded) > CACHED:
            # A task that still runs it keeps its functions and their globals.
            sys.modules.pop(_loaded.popitem(last=False)[0], None)
    return program


def _run(source: str, name: str) -> Program:
    # Under its own name in sys.modules, where dataclasses and pickle look.
    module = types.ModuleType(name)
    sys.modules[name] = module
    try:
        exec(compile(source, "job.py", "exec"), module.__dict__)
        return _program(module)
    except BaseException as e:  # it may raise anything, even SystemExit
        sys.modules.pop(name, None)
        if isinstance(e, KeyboardInterrupt):
            raise
        why = str(e) if isinstance(e, _NoProgram) else f"{type(e).__name__}: {e}"
        raise ValueError(f"job file: {why}") from e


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
