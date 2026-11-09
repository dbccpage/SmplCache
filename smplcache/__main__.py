# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""
Entry point for `python -m smplcache`.
"""

from __future__ import annotations

import sys

from smplcache.cli import main

if __name__ == "__main__":
    sys.exit(main())
