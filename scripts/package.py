#!/usr/bin/env python3
"""Create a source-only package from the current tree without reading home-directory secrets."""
import hashlib
import io
from pathlib import Path
import sys
import tarfile

ROOT=Path(__file__).resolve().parents[1]
FIXED=['CMakeLists.txt','README.md','docs/ARCHITECTURE.md','docs/BENCHMARK.md',
       'scripts/benchmark.py','scripts/package.py','scripts/teacher_check.py',
       'scripts/teacher_run.sh','scripts/run-acceptance.sh','scripts/run-bench.sh',
       'scripts/run-course-benchmark.sh','scripts/run-fault-matrix.sh',
       'scripts/run-mp-smoke.sh','scripts/run-short-bench.sh','integration/teacher/CMakeLists.txt']

def main():
    target=Path(sys.argv[1])
    files=[ROOT/p for p in FIXED]
    for folder in ('src','bench','tests','include/tsdb','integration/teacher','integration/teacher/tests'):
        files.extend(p for p in (ROOT/folder).iterdir() if p.suffix in ('.h','.hpp','.cpp'))
    contents={}
    for p in sorted(files):
        if p.resolve()!=p or not p.is_file():
            raise ValueError(p)
        contents[p.relative_to(ROOT).as_posix()]=p.read_bytes()
    contents['SOURCE.sha256']=''.join(
        f'{hashlib.sha256(data).hexdigest()}  {name}\n' for name,data in contents.items()).encode()
    with tarfile.open(target,'x:gz') as pack:
        for name,data in contents.items():
            meta=tarfile.TarInfo('tsdb/'+name)
            meta.mode=0o755 if name.endswith(('.py','.sh')) else 0o644
            meta.size=len(data)
            pack.addfile(meta,io.BytesIO(data))
    print(target,hashlib.sha256(target.read_bytes()).hexdigest())

if __name__=='__main__':
    main()
