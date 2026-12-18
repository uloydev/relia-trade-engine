#!/usr/bin/env python3
"""Index shareable measurements without copying live voter data, seed credentials, or sessions."""

import argparse
import hashlib
import json
import subprocess
from pathlib import Path


NAMES = {'report.json', 'summary.json', 'histograms.json', 'attribution.json', 'spans.csv', 'run.json',
         'reconciliation.json', 'slot-ledger.jsonl', 'slot-windows.json', 'provenance.json', 'stopped-verify.json',
         'native-trace.csv', 'stages.csv', 'gates.json'}


def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(262144), b''):
            h.update(chunk)
    return h.hexdigest()


def write(root, decisions, extra):
    root = root.resolve(strict=True)
    files = {p for p in root.rglob('*') if p.name in NAMES and p.is_file() and not p.is_symlink()}
    for name in extra:
        p = (root / name).resolve(strict=True)
        if not p.is_relative_to(root) or not p.is_file():
            raise ValueError('artifact must be a regular file in evidence root')
        files.add(p)
    index = [{'path': str(p.relative_to(root)), 'bytes': p.stat().st_size, 'sha256': digest(p)} for p in sorted(files)]
    if not index or not isinstance(decisions, dict):
        raise ValueError('empty evidence or invalid decisions')
    manifest = dict(scope='local shared host; not cloud acceptance', stages=decisions, files=index,
                    base_revision=subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(),
                    provenance='Uncommitted benchmark worktree. See per-run executable digests and fixture manifests.')
    with (root / 'manifest.json').open('x') as f:
        json.dump(manifest, f, indent=2)
        f.write('\n')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path)
    parser.add_argument('--decisions', type=Path, required=True)
    parser.add_argument('--include', action='append', default=[])
    args = parser.parse_args()
    write(args.root, json.loads(args.decisions.read_text()), args.include)
