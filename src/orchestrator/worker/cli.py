"""Worker entry point fails closed until an authorized runner is implemented."""

import sys


def main() -> None:
    print("Worker execution is unavailable in the LLM-8 foundation.", file=sys.stderr)
    raise SystemExit(2)
