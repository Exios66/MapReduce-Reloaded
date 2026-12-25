"""Loads Python job files (ADR 0029): one module that defines a Program named
program, as the example programs do, so that workers run new code without a
rebuild. Go job files (ADR 0015) are go/internal/jobfile's.

A job file may import what its worker's Python has installed. It is not
sandboxed: it can do whatever the worker's user can (ADR 0018).
"""

import sys
import types

from mapreduce_reloaded.api import Mapper, Program, Reducer

# The largest job file accepted, in bytes, as go/internal/jobfile.MaxSize.
MAX_SIZE = 1 << 20

# The module's name in sys.modules, where dataclasses and pickle look: always
# the last job file loaded, as a worker runs one attempt at a time.
_NAME = "mapreduce_job"


def load(source: str) -> Program:
    """Runs source as a new module and returns its program, so that nothing an
    attempt leaves in the module's variables reaches the next one. Raises
    ValueError if it is too big, raises anything, or defines no valid program;
    but an OSError or a MemoryError, which may be the machine's, as it is."""
    if (n := len(source.encode(errors="surrogatepass"))) > MAX_SIZE:
        raise ValueError(f"job file: it is {n} bytes; the limit is 1 MiB")
    module = sys.modules[_NAME] = types.ModuleType(_NAME)
    try:
        exec(compile(source, "job.py", "exec"), module.__dict__)
        return _program(module)
    except (KeyboardInterrupt, OSError, MemoryError):
        raise
    except BaseException as e:  # it may raise anything, even SystemExit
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
