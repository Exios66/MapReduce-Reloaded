"""Runs MapReduce jobs, mirroring go/cmd/mr:

    python -m mapreduce_reloaded run --local [-m M] [-r R] [--param NAME=VALUE]...
        [--input-format text|kv] [--output-format text|kv]
        [--intermediate-codec none|zstd|snappy] [--output-codec none|zstd|snappy]
        PROGRAM OUTPUT_DIR INPUT...

PROGRAM is an example name, such as wordcount, module:attribute naming a
Program, or the path of a Python job file, ending in .py (ADR 0029). Inputs
may be files or glob patterns. Each --param is passed to the program, which
reads it from ctx.params. Counters are printed to standard error. Only local
mode exists here (§4.7): go/cmd/mr submits jobs to a cluster. Compression needs
the optional zstandard and python-snappy packages.
"""

import argparse
import importlib
import sys
import tempfile

from mapreduce_reloaded import jobfile, local, split
from mapreduce_reloaded.api import JobSpec, Program
from mapreduce_reloaded.formats import kv, output_format


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m mapreduce_reloaded")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="run a job")
    run.add_argument("--local", action="store_true", help="run every task in this process")
    run.add_argument("-m", type=int, default=0, help="number of map tasks")
    run.add_argument("-r", type=int, default=1, help="number of reduce tasks")
    run.add_argument(
        "--param",
        type=param,
        action="append",
        default=[],
        metavar="NAME=VALUE",
        help="a parameter for the program; may be repeated",
    )
    for flag in ("--input-format", "--output-format"):
        run.add_argument(flag, choices=("text", "kv"), default="text", help="record format")
    for flag, what in (("intermediate", "map output"), ("output", "kv output")):
        run.add_argument(
            f"--{flag}-codec", choices=tuple(kv.CODECS), default="none", help=f"compresses {what}"
        )
    run.add_argument("program")
    run.add_argument("output")
    run.add_argument("inputs", nargs="+")
    args = parser.parse_args(argv)

    if not args.local:
        parser.error("only --local is supported so far")
    try:
        split.expand(args.inputs)  # fail here, not mid-job, if a pattern matches nothing
        spec = JobSpec(
            program=load(args.program),
            inputs=tuple(args.inputs),
            output=args.output,
            r=args.r,
            m=args.m,
            params=dict(args.param),
            input_format=args.input_format,
            output_format=args.output_format,
            intermediate_codec=args.intermediate_codec,
            output_codec=args.output_codec,
        )
        output_format(spec.output_format, spec.output_codec)
    except (ImportError, AttributeError, TypeError, ValueError, OSError) as e:
        parser.error(str(e))
    with tempfile.TemporaryDirectory(prefix="mr-") as work:
        counts = local.run(spec, work)
    for name in sorted(counts):
        print(f"{name}\t{counts[name]}", file=sys.stderr)


def param(arg: str) -> tuple[str, str]:
    """Parses a NAME=VALUE parameter."""
    name, sep, value = arg.partition("=")
    if not name or not sep:
        raise argparse.ArgumentTypeError(f"{arg!r} is not NAME=VALUE")
    return name, value


def load(name: str) -> Program:
    """Returns the Program named by an example name, module:attribute or the
    path of a job file."""
    if name.endswith(".py"):
        with open(name, encoding="utf-8") as f:
            return jobfile.load(f.read())
    module, _, attr = name.partition(":")
    if not attr:
        module, attr = f"mapreduce_reloaded.examples.{name}", "program"
    program = getattr(importlib.import_module(module), attr)
    if not isinstance(program, Program):
        raise TypeError(f"{name} is a {type(program).__name__}, not a Program")
    return program


if __name__ == "__main__":
    main()
