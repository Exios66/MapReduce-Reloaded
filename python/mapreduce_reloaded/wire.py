"""Converts between the RPC messages of proto/mapreduce/v1 and the in-process
types the coordinator and workers use, mirroring go/internal/wire, and checks
a JobSpec message as go/pkg/api's JobSpec.Validate does.

The Python coordinator never runs user code, so it loads no job file, in Go
or in Python, and cannot look up a Go program. It accepts a job that names a
built-in program or carries a job file; a job file that does not load fails
its first attempt as a fatal task failure, and with it the job (#198).
"""

import os
import re
from collections.abc import Mapping, Sequence
from dataclasses import replace
from urllib.parse import quote, unquote, urlsplit

from mapreduce_reloaded import api, jobfile, udfhost
from mapreduce_reloaded.examples import NAMES
from mapreduce_reloaded.formats import Split
from mapreduce_reloaded.gen.mapreduce.v1 import types_pb2
from mapreduce_reloaded.partition import partition
from mapreduce_reloaded.split import MAX_SPLITS

# The programs built into the workers (go/examples and examples).
PROGRAMS = frozenset(NAMES)

# The most reduce tasks a job may have, as go/pkg/api.MaxReduceTasks.
MAX_REDUCE_TASKS = 10_000

# The languages of job files: JobSpec.program_source is in GO, and
# python_source in PYTHON.
GO = "go"
PYTHON = "python"

# The values of JobSpec.shuffle: where map output waits for the reduce tasks
# (ADR 0026). Empty means SHUFFLE_WORKER.
SHUFFLE_WORKER = "worker"
SHUFFLE_STORAGE = "storage"

_INPUT_FORMATS = ("", "text", "kv")
_CODECS = ("", "none", "zstd", "snappy")


def validate(m: types_pb2.JobSpec, programs=PROGRAMS) -> list[str]:
    """Returns validation messages for m, worded as go/pkg/api.JobSpec.Validate,
    or an empty list if these checks pass. programs names the workers' built-in
    programs; a job file bypasses that lookup. Path ValueErrors
    become messages. This does not read files or validate user code."""
    errs = []
    source = m.python_source or m.program_source
    if (n := len(source.encode())) > jobfile.MAX_SIZE:
        errs.append(f"wire: {m.program}: job file is {n} bytes; the limit is 1 MiB")
    elif m.python_source and m.program_source:
        errs.append(f"wire: {m.program}: the job has both a Go and a Python job file")
    elif m.python_source and not m.program.endswith(".py"):
        errs.append(f"wire: {_q(m.program)}: the name of a Python job file must end in .py")
    elif not source and m.program not in programs:
        errs.append(f"wire: unknown program {_q(m.program)}")
    if m.partitioner not in ("", "hash"):
        errs.append(f"wire: unknown partitioner {_q(m.partitioner)}")
    if m.shuffle not in ("", SHUFFLE_WORKER, SHUFFLE_STORAGE):
        errs.append(f"wire: unknown shuffle {_q(m.shuffle)}; it must be worker or storage")
    for uri in m.inputs:
        try:
            path(uri)
        except ValueError as e:
            errs.append(str(e))
    try:
        output = path(m.output)
    except ValueError as e:
        errs.append(str(e))
        output = m.output
    if not m.inputs:
        errs.append("no Inputs")
    # As Go, of the path: "file:" names none.
    if not output:
        errs.append("no Output")
    if m.num_reduce_tasks == 0:
        errs.append("number of reduce tasks R must be at least 1")
    if m.num_reduce_tasks > MAX_REDUCE_TASKS:
        errs.append(
            f"number of reduce tasks R is {m.num_reduce_tasks}; the most is {MAX_REDUCE_TASKS}"
        )
    if m.num_map_tasks > MAX_SPLITS:
        errs.append(f"number of map tasks M is {m.num_map_tasks}; the most is {MAX_SPLITS}")
    if m.input_format not in _INPUT_FORMATS:
        errs.append(f"formats: unknown format {_q(m.input_format)}")
    if m.intermediate_codec not in _CODECS:
        errs.append(f"intermediate codec: mrkv: unsupported_codec: {_q(m.intermediate_codec)}")
    if m.output_codec not in _CODECS:
        errs.append(f"output codec: mrkv: unsupported_codec: {_q(m.output_codec)}")
    elif m.output_format not in _INPUT_FORMATS:
        errs.append(f"formats: unknown format {_q(m.output_format)}")
    elif m.output_codec not in ("", "none") and m.output_format != "kv":
        name = m.output_format or "text"
        errs.append(f"formats: output format {_q(name)} takes no codec; only kv does")
    return errs


def path(uri: str) -> str:
    """Returns the local path of a file:// URI, which must name no host but
    localhost. File URI paths are percent-decoded; strings with no scheme are
    returned unchanged after validation. Raises ValueError for control characters,
    malformed percent escapes, unsupported schemes, remote file hosts, NUL bytes
    in decoded file paths, or malformed URLs rejected by urlsplit."""
    _parse(uri)
    try:
        u = urlsplit(uri)
    except ValueError as e:
        raise ValueError(f"wire: parse {_q(uri)}: {e}") from None
    if u.scheme == "":
        return uri
    if u.scheme != "file":
        raise ValueError(f"wire: {_q(uri)}: Python stores only local files")
    if u.netloc not in ("", "localhost"):
        raise ValueError(f"wire: {_q(uri)} names a remote host")
    # As Go, an escape that is not UTF-8 names that byte, not U+FFFD.
    p = unquote(u.path, errors="surrogateescape")
    if "\x00" in p:  # no file system takes it
        raise ValueError(f"wire: {_q(uri)} names a path with a NUL byte")
    return p


def uri(p: str) -> str:
    """Returns the file:// URI of path p, made absolute."""
    return "file://" + quote(os.fsencode(os.path.abspath(p)))


def input_split(s: Split) -> types_pb2.InputSplit:
    """Returns the wire form of s, naming its file by absolute URI."""
    return types_pb2.InputSplit(uri=uri(s.path), offset=s.start, length=s.end - s.start)


class CannotRun(Exception):
    """This worker cannot run the job, though another may."""


def job_spec(
    m: types_pb2.JobSpec,
    programs: Mapping[str, api.Program],
    go_host: Sequence[str] = (),
) -> api.JobSpec:
    """Returns the job m describes. Its program is one of programs, or a
    Python job file, which it loads, or a Go one, which runs in the host that
    the command go_host starts (ADR 0029). Raises CannotRun for a Go job
    file without that, and ValueError if the job is not valid."""
    go = bool(m.program_source) and not m.python_source
    if go and not go_host:
        raise CannotRun(f"{m.program} is a Go job file, and this worker has no -mr to run it with")
    if errs := validate(m, programs):
        raise ValueError("; ".join(errs))
    if go:
        p = udfhost.program(m, go_host)
    elif not m.python_source:
        p = programs[m.program]
    else:
        try:
            p = jobfile.load(m.python_source)
        except ValueError as e:
            raise ValueError(f"wire: {m.program}: {e}") from e
    if m.partitioner == "hash":
        p = replace(p, partitioner=partition)
    if not m.use_combiner:
        p = replace(p, combiner=None)
    return api.JobSpec(
        program=p,
        inputs=tuple(path(u) for u in m.inputs),
        output=path(m.output),
        r=m.num_reduce_tasks,
        split_size=m.split_size_bytes,
        m=m.num_map_tasks,
        input_format=m.input_format,
        output_format=m.output_format,
        params=dict(m.params),
        intermediate_codec=m.intermediate_codec,
        output_codec=m.output_codec,
    )


def split(m: types_pb2.InputSplit) -> Split:
    """Returns the split m describes."""
    return Split(path(m.uri), m.offset, m.offset + m.length)


_KINDS = {types_pb2.TASK_KIND_MAP: "map", types_pb2.TASK_KIND_REDUCE: "reduce"}


def task_id(m: types_pb2.TaskAttemptId) -> api.TaskID:
    """Returns the attempt m names, in the form user code sees."""
    if m.task.kind not in _KINDS:
        raise ValueError(f"wire: task kind {m.task.kind}")
    return api.TaskID(_KINDS[m.task.kind], m.task.index, m.attempt)


_CONTROL = re.compile("[\x00-\x1f\x7f]")
_BAD_ESCAPE = re.compile("%(?![0-9A-Fa-f]{2})")


def _parse(uri: str):
    """Rejects what Go's url.Parse rejects in a URI or a path: control
    characters, and a % not followed by two hex digits."""
    if _CONTROL.search(uri):
        raise ValueError(f"wire: parse {_q(uri)}: net/url: invalid control character in URL")
    if m := _BAD_ESCAPE.search(uri):
        bad = uri[m.start() : m.start() + 3]
        raise ValueError(f"wire: parse {_q(uri)}: invalid URL escape {_q(bad)}")


_ESCAPES = {
    "\a": r"\a",
    "\b": r"\b",
    "\f": r"\f",
    "\n": r"\n",
    "\r": r"\r",
    "\t": r"\t",
    "\v": r"\v",
    "\\": "\\\\",
    '"': '\\"',
}


def _q(s: str) -> str:
    """Quotes s as Go's %q does: backslash escapes for quotes, backslashes
    and control characters, and hex escapes (x, u or U) for other
    unprintable ones."""
    out = []
    for c in s:
        if c in _ESCAPES:
            out.append(_ESCAPES[c])
        elif c.isprintable():
            out.append(c)
        elif ord(c) < 0x80:
            out.append(f"\\x{ord(c):02x}")
        elif ord(c) <= 0xFFFF:
            out.append(f"\\u{ord(c):04x}")
        else:
            out.append(f"\\U{ord(c):08x}")
    return '"' + "".join(out) + '"'
