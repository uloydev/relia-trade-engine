#!/usr/bin/env python3
"""Copy and visual-slop gate for client code. Runs only when web/ exists."""
from __future__ import annotations

import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
TARGET = ROOT / "web"

BANNED = re.compile(
    r"\b(seamless|revolutionary|cutting[ -]edge|next[ -]generation|ai[ -]powered|"
    r"effortless|ultimate|powerful|game[ -]changer)\b",
    re.IGNORECASE,
)
EM_DASH = re.compile("\u2014")
EMOJI = re.compile("[\U0001F300-\U0001FAFF\u2600-\u27BF]")

SUFFIXES = {".ts", ".tsx", ".js", ".jsx", ".css", ".html", ".md"}


def main() -> int:
    if not TARGET.exists():
        print("ui-copy: web/ not present, nothing to check")
        return 0

    failures = 0
    for path in sorted(TARGET.rglob("*")):
        if not path.is_file() or path.suffix not in SUFFIXES:
            continue
        if any(part in {"node_modules", "dist", "build", ".vite"} for part in path.parts):
            continue
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            for label, pattern in (("em dash", EM_DASH), ("emoji", EMOJI), ("buzzword", BANNED)):
                if pattern.search(line):
                    print(f"{path}:{number}: {label}: {line.strip()}")
                    failures += 1
    if failures:
        print(f"ui-copy: {failures} violation(s)")
        return 1
    print("ui-copy: clean")
    return 0


if __name__ == "__main__":
    sys.exit(main())
