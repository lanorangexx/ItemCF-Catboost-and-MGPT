"""Take a contiguous minute-aligned pressure clip from the longer holdout replay."""
import json
from pathlib import Path
import shutil
import sys


def main(source, target):
    if (target / 'READY').is_file():
        return
    manifest = json.loads((source / 'manifest.jsonl').read_text())
    target.mkdir(parents=True, exist_ok=True)
    until = manifest['until_ts']
    count = 0
    tmp = target / 'events.jsonl.part'
    with (source / 'events.jsonl').open('rb') as original, tmp.open('wb') as output:
        for line in original:
            timestamp = json.loads(line)['event_ts']
            if timestamp >= until:
                break
            output.write(line)
            count += 1
            if count == 700_000:
                until = min(until, (timestamp // 60 + 1) * 60)
    assert count >= 700_000 and until >= manifest['from_ts'] + 36 * 60
    tmp.replace(target / 'events.jsonl')
    shutil.copyfile(source / 'preload.jsonl', target / 'preload.jsonl')
    record = {k: manifest[k] for k in ('data_version', 'from_ts', 'observed_users')}
    record.update(until_ts=until, events=count)
    (target / 'manifest.jsonl').write_text(json.dumps(record) + '\n')
    (target / 'READY').touch()
    print(json.dumps(record), flush=True)


if __name__ == '__main__':
    main(*map(Path, sys.argv[1:]))
