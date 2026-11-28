"""Shared defaults and logging setup for the AIS pipeline.

Kept in one place so ``ingest.py``, ``transform.py`` and ``publish.py`` cannot
drift apart on path defaults.  Runtime artifacts live under ``data/`` so the
project root stays code + configuration only.
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import date
from logging.handlers import RotatingFileHandler

DEFAULT_DB_PATH = "data/maritime_prod.duckdb"
DEFAULT_LOG_DIR = "data/logs"
DEFAULT_SERVING_DB = "data/maritime_serving.duckdb"
DEFAULT_SERVING_PARQUET_DIR = "data/serving"

# Position movement enrichment (Phase 4).  These are analytical thresholds,
# not ingestion settings: they are written into the per-run SQL scope.
DEFAULT_AIS_GAP_THRESHOLD_MINUTES = 30.0
DEFAULT_AIS_MAX_PLAUSIBLE_SPEED_KNOTS = 60.0

# Vessel activity segmentation (Phase 6).  Speed boundaries in knots:
#   <= stationary_max          -> STATIONARY
#   <= slow_max                -> SLOW_MOVEMENT
#   <= high_speed_min          -> MOVING
#   >  high_speed_min          -> HIGH_SPEED
# A missing speed is UNKNOWN; an observation after a signal gap is SIGNAL_GAP.
# The values are configurable through the matching AIS_ACTIVITY_* variables.
DEFAULT_AIS_ACTIVITY_STATIONARY_MAX_KNOTS = 0.5
DEFAULT_AIS_ACTIVITY_SLOW_MAX_KNOTS = 3.0
DEFAULT_AIS_ACTIVITY_HIGH_SPEED_MIN_KNOTS = 15.0

# Port detection and port calls (Phase 7).  A position is inside a port when
# its great-circle distance to the nearest port is at most the radius.  A run
# of continuous presence becomes a port call only when it lasts at least the
# minimum dwell.  Both are configuration, not business literals; the defaults
# are tuned to the short Singapore snapshot used to validate the pipeline and
# should be raised for production traffic.
DEFAULT_AIS_PORT_DETECTION_RADIUS_NM = 3.0
DEFAULT_AIS_MIN_PORT_DWELL_MINUTES = 10.0

# Dense port areas.  A stationary vessel can alternate between nearby terminals
# as the nearest port changes.  Two contiguous presence runs are merged into one
# visit only when their ports are at most this far apart; a run separated by an
# observation outside every radius is never merged.  Destination matching uses a
# wider radius (restricted to the same country) so a broad code such as SGSIN
# can match a terminal such as SGTPG without matching a port across a border.
DEFAULT_AIS_PORT_AREA_RADIUS_NM = 5.0
DEFAULT_AIS_DESTINATION_MATCH_RADIUS_NM = 15.0

# Date dimension (Phase 8).  The calendar is generated locally for an inclusive
# range.  The default is deliberately wide: it covers any realistic AIS
# timestamp, costs ~37k rows, and keeps date_key stable across runs.  A range
# change regenerates the dimension and rebuilds the daily fact.
DEFAULT_DATE_DIM_START = date(2000, 1, 1)
DEFAULT_DATE_DIM_END = date(2100, 12, 31)

# External reference datasets (enrichment Phase 1).  These are raw source
# files, not runtime output, so they live under datasets/ and are only read by
# the reference loader.
DEFAULT_UPPLY_PORTS_CSV = "datasets/UPPLY-SEAPORTS.csv"
DEFAULT_UNLOCODE_GLOB = (
    "datasets/artifacts/release/csv/UNLOCODE CodeListPart*.csv"
)
DEFAULT_MARITIME_AREAS_SHP = (
    "datasets/EEZ_land_union_v4_202410/"
    "EEZ_land_union_v4_202410/EEZ_land_union_v4_202410.shp"
)

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
LOG_DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


def setup_logging(level: str, log_dir: str | None = None) -> None:
    """Configure console logging, plus a rotating file handler when asked.

    ``log_dir=None`` is for the standalone ``transform.py`` CLI: it should not
    write into the daemon's log file.
    """
    formatter = logging.Formatter(LOG_FORMAT, datefmt=LOG_DATE_FORMAT)

    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    root.handlers.clear()

    console = logging.StreamHandler(stream=sys.stdout)
    console.setFormatter(formatter)
    root.addHandler(console)

    if log_dir is None:
        return

    try:
        os.makedirs(log_dir, exist_ok=True)
        file_handler = RotatingFileHandler(
            os.path.join(log_dir, "ingest.log"),
            maxBytes=10 * 1024 * 1024,
            backupCount=5,
            encoding="utf-8",
        )
        file_handler.setFormatter(formatter)
        root.addHandler(file_handler)
    except OSError as exc:  # pragma: no cover - disk/permission issues
        logging.getLogger("ais.settings").warning(
            "File logging disabled (%s); continuing with console only", exc
        )
