from __future__ import annotations
import logging
import sys
import os
from cairn.config import config


def _make_logger() -> logging.Logger:
    level = getattr(logging, config.log_level.upper(), logging.INFO)
    fmt = logging.Formatter(
        fmt="%(asctime)s.%(msecs)03d [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(fmt)

    log = logging.getLogger("cairn")
    log.setLevel(level)
    log.addHandler(handler)

    # File handler
    os.makedirs("logs", exist_ok=True)
    fh = logging.FileHandler("logs/app.log", encoding="utf-8")
    fh.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
    log.addHandler(fh)

    return log


logger = _make_logger()
