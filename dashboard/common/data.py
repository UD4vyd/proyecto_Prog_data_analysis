"""Loading of the Gold Parquet files with pandas, the only data source of the dashboards.

The Gold DAGs write three kinds of files to datalake_gold/, all in one long layout (section, topic, period, dim_1,
dim_2, metric, value, label, computed_at):

    governance_YYYYMMDD_HHMMSS.parquet     gold_processing, daily      governance dashboard
    storytelling_YYYYMMDD_HHMMSS.parquet   gold_processing, daily      storytelling dashboard (history)
    current_YYYYMMDD_HHMMSS.parquet        gold_current, on Silver     storytelling dashboard (now)

The dashboards always take the newest file of each kind, so a new Gold run shows up on the next refresh without a
restart. Spark writes into a hidden folder first and then moves the finished file, so the glob below never sees
a file that is still being written.
"""
import os
from functools import lru_cache
from pathlib import Path

import pandas as pd

PROJECT_DIR = Path(__file__).resolve().parents[2]
GOLD_DIR = Path(os.environ.get("GOLD_DIR", PROJECT_DIR / "datalake_gold"))
COLUMNS = ["section", "topic", "period", "dim_1", "dim_2", "metric", "value", "label", "computed_at"]
DAG_OF = {"governance": "gold_processing", "storytelling": "gold_processing", "current": "gold_current"}
STORY_KINDS = ("storytelling", "current")  # history (daily) and now (hourly), combined by load_story


class GoldFileMissing(FileNotFoundError):
    """No Gold file of the requested kind exists yet (run the gold_processing DAG)."""


def latest_file(kind, gold_dir=None):
    """Newest Gold file of a kind (governance, storytelling or current). The timestamp in the name sorts in time."""
    files = sorted(Path(gold_dir or GOLD_DIR).glob(f"{kind}_*.parquet"))
    if not files:
        raise GoldFileMissing(f"No {kind}_*.parquet in {gold_dir or GOLD_DIR}. "
                              f"Trigger the {DAG_OF.get(kind, 'Gold')} DAG.")
    return files[-1]


@lru_cache(maxsize=4)
def _read(path, mtime):
    """Read one file. The modification time is part of the cache key, so a rewritten file is read again."""
    frame = pd.read_parquet(path)
    missing = set(COLUMNS) - set(frame.columns)
    if missing:
        raise ValueError(f"{path}: Gold columns missing {sorted(missing)}")
    if frame.empty:
        raise ValueError(f"{path}: the Gold file has no rows. Check the last gold_processing run.")
    frame["period"] = pd.to_datetime(frame["period"])
    frame["computed_at"] = pd.to_datetime(frame["computed_at"], utc=True)
    return frame


def load(kind, gold_dir=None):
    """Return (DataFrame, file name) of the newest Gold file of a kind."""
    path = latest_file(kind, gold_dir)
    return _read(str(path), path.stat().st_mtime), path.name


def load_story(gold_dir=None):
    """Newest storytelling_* (history) and current_* (now) files combined into one frame for the storytelling app.

    Returns (DataFrame, files) with files = {kind: (file name, computed_at) or None if there is no file yet}.
    The current file supplies its own sections and the history file every other section. Normally they do not
    overlap; a storytelling file written before the split (2026-12) still has current_situation and the alert
    sections, and the fresher current file wins for those. Without a current file the history is shown alone.
    Raises GoldFileMissing only when neither kind has a file.
    """
    paths = {}
    for kind in STORY_KINDS:
        try:
            paths[kind] = latest_file(kind, gold_dir)
        except GoldFileMissing:
            paths[kind] = None
    if not any(paths.values()):
        raise GoldFileMissing(f"No storytelling_*.parquet or current_*.parquet in {gold_dir or GOLD_DIR}. "
                              "Trigger the gold_processing and gold_current DAGs.")
    return _combine(tuple((str(p), p.stat().st_mtime) if p else None for p in paths.values()))


@lru_cache(maxsize=2)
def _combine(keys):
    """Concatenate once per pair of files (path and modification time of each, None when missing): every callback
    of the app asks for the data, and the history file has more than a million rows."""
    frames, files = {}, {}
    for kind, key in zip(STORY_KINDS, keys):
        files[kind] = None
        if key is not None:
            frames[kind] = _read(*key)
            files[kind] = (Path(key[0]).name, computed_at(frames[kind]))
    history, now = frames.get("storytelling"), frames.get("current")
    if history is not None and now is not None:
        history = history[~history["section"].isin(now["section"].unique())]
    combined = pd.concat([f for f in (history, now) if f is not None], ignore_index=True)
    return combined, files


def section(gold, name, topic=None):
    """Rows of one section (and topic). Returns a copy, so callers can add columns freely."""
    rows = gold[gold["section"] == name]
    if topic is not None:
        rows = rows[rows["topic"] == topic]
    return rows.copy()


def computed_at(gold):
    """Moment of the Gold run that produced the file (UTC)."""
    return gold["computed_at"].max()
