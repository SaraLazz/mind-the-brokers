"""Convenience entry point, also usable from inside broker_benchmark/."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from broker_benchmark.__main__ import main

if __name__ == '__main__':
    raise SystemExit(main())
