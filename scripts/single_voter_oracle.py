#!/usr/bin/env python3
"""Run stopped_verify after shutdown; seal a per-stage ramp decision."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import subprocess

from single_voter_runs import CASES, ROOT, require, require_legacy_fixture, save, sha


def verify(stage, binary):
    require_legacy_fixture(stage/'data')
    run = json.loads((stage/'run.json').read_text())
    require(run['stage'] == stage.name and stage.name.startswith('s5-') and stage.name in CASES and
            run['node_exit'] == 0 and run['workload'] == 'markets', 'expected stopped S5 market fixture')
    ledger = stage/'client/slot-ledger.jsonl'
    m = run['measurements']
    require(sha(ledger) == m['ledger_sha256'], 'ledger seal mismatch')
    cmd = [str(binary), '--ledger', str(ledger), '--slots', str(m['planned']), '--account', '1',
           '--funding', '10000000', '--data', str(stage/'data')]
    check = dict(safe_to_ramp=False, oracle_sha256=sha(binary), ledger_sha256=m['ledger_sha256'], command=cmd)
    try:
        with (stage/'oracle.stdout').open('xb') as so, (stage/'oracle.stderr').open('xb') as se:
            result = subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=so, stderr=se, env={'PATH':os.defpath},
                                    timeout=300)
        check['oracle_exit'] = result.returncode
        require(result.returncode == 0, 'offline verifier failed')
        proof = json.loads((stage/'oracle.stdout').read_text())
        src, = proof['ledgers']
        copy, = proof['copies']
        rows = copy['rows']
        require(proof['verified'] and src['ledger_sha256'] == check['ledger_sha256'] and
                all(src[k] == m[k] for k in ('issued','planned','validated','returned')), 'oracle input mismatch')
        check.update(rows=rows, audited_deals=copy['audited_deals'], state_sha256=copy['state_sha256'],
                     committed_log_id=copy['committed_log_id'])
        check['safe_to_ramp'] = (run['resource_safe'] and run['errors'] == 0 and
                m['issued'] == m['validated'] == rows['successful_acks_verified'] == rows['deals'] == copy['audited_deals'] and
                rows['committed_without_validated_ack'] == rows['unacked_without_committed_result'] == 0)
    finally:
        check['raw_files'] = {p.name:dict(sha256=sha(p),mode=oct(p.stat().st_mode & 0o777))
                              for p in (stage/'oracle.stdout',stage/'oracle.stderr') if p.is_file()}
        save(stage/'oracle-check.json', check)
    print(json.dumps(check), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('stage', type=Path)
    parser.add_argument('--binary', required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    with (ROOT/'scripts/quorum_diagnostic.py').open() as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        verify(args.stage.resolve(strict=True), args.binary.resolve(strict=True))
