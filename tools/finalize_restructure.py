#!/usr/bin/env python
"""
Finalize repository reorganization by moving original files into the new layout.

This script is NON-DESTRUCTIVE: it creates backups of any destination that exists
before moving. It will move a small, curated set of files commonly present in
this project. Review the mapping below and run from the repo root.

Usage:
  python tools/finalize_restructure.py

"""
import shutil
from pathlib import Path
from datetime import datetime

ROOT = Path(__file__).resolve().parents[1]
TS = datetime.now().strftime('%Y%m%d_%H%M%S')

MAPPINGS = [
    # (source, destination)
    (ROOT / '00_setup' / 'connection_config.json', ROOT / 'config' / 'connection_config.json'),
    (ROOT / '00_setup' / 'install_requirements.sh', ROOT / 'src' / '00_setup' / 'install_requirements.sh'),
    (ROOT / '00_setup' / 'verify_setup.py', ROOT / 'src' / '00_setup' / 'verify_setup.py'),
    (ROOT / '00_setup' / 'README.md', ROOT / 'src' / '00_setup' / 'README.md'),
    (ROOT / 'data' / 'online_retail_II.csv', ROOT / 'data' / 'raw' / 'online_retail_II.csv'),
    (ROOT / 'data' / 'online_retail_II.xlsx', ROOT / 'data' / 'raw' / 'online_retail_II.xlsx'),
]


def backup_path(p: Path) -> Path:
    return p.with_suffix(p.suffix + f'.bak.{TS}')


def safe_move(src: Path, dst: Path):
    print(f"Processing: {src} -> {dst}")
    if not src.exists():
        print(f"  SKIP: source not found: {src}")
        return

    dst.parent.mkdir(parents=True, exist_ok=True)

    if dst.exists():
        b = backup_path(dst)
        print(f"  BACKUP: destination exists, moving to {b}")
        dst.rename(b)

    # Move src to dst
    try:
        shutil.move(str(src), str(dst))
        print(f"  MOVED: {src} -> {dst}")
    except Exception as e:
        print(f"  ERROR moving {src} -> {dst}: {e}")


def main():
    print("Starting finalize_restructure (non-destructive moves)")
    for s, d in MAPPINGS:
        safe_move(s, d)

    print("Done. Review backups (files ending with .bak.<timestamp>) before deleting originals.")


if __name__ == '__main__':
    main()
