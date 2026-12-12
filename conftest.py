"""Pytest/unittest bootstrap: make the workspace package importable.

The project is a flat library directory (no install metadata); running the
test harness from /workspace or from a tests subdirectory should still
resolve ``import tokentempo``.
"""
import os
import sys

_ROOT = os.path.dirname(os.path.abspath(__file__))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)
