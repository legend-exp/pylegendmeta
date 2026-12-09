from __future__ import annotations

import re
import warnings
from functools import cached_property

try:
    import polars as pl
except ImportError as e:
    msg = "legendmeta.tables needs polars, install it with: pip install 'pylegendmeta[tables]'"
    raise ImportError(msg) from e
from dbetto import AttrsDict, TextDB

from .utils import expand_runs

_OVERWRITE_PATTERN = r".*-overwrite\.(yaml|json)$"
"""Hand-tuned ``dataprod/overrides`` files, as opposed to checked-in artifacts."""


def _resolve_runinfo(lmeta):
    """Get runinfo dict, handling metadata layout differences."""
    try:
        return lmeta.datasets.runinfo
    except (AttributeError, FileNotFoundError):
        return lmeta.dataprod.runinfo


def _resolve_statuses_on(lmeta):
    """Return a callable ``(ts, category) -> statuses dict``, also handling
    metadata layout differences."""
    try:
        _ = lmeta.datasets.statuses
        return lmeta.datasets.statuses.on
    except (AttributeError, FileNotFoundError):
        return lambda ts, category="all": (
            lmeta.dataprod.config.on(ts, category=category).analysis
        )


def _textdb_to_df(db) -> pl.DataFrame:
    """Materialize a TextDB directory of records as a Polars DataFrame.

    Nested sub-directories are skipped (with warning) — their schema is
    unknown so it's unclear how to merge those with the top-level table.
    """
    file_items, dir_names = [], []
    for k, v in db.items():
        if isinstance(v, TextDB):
            dir_names.append(k)
        else:
            file_items.append(v)

    if dir_names:
        warnings.warn(
            f"_textdb_to_df: skipping {len(dir_names)} sub-directories: {dir_names}",
            stacklevel=2,
        )

    return pl.from_dicts(file_items, strict=False, infer_schema_length=None)


def _parse_cycle_key(key: str) -> dict:
    """Split a DAQ cycle key into its component fields.

    Keys look like ``l200-p02-r008-cal-20230111T203016Z``; the original
    string is preserved under ``key`` and ``period``/``run`` are returned as
    integers so the row joins on the :attr:`LegendMetadataTables.runinfo` key columns.
    """
    experiment, period, run, datatype, timestamp = re.split(r"\W+", key)
    return {
        "key": key,
        "experiment": experiment,
        "period": int(period.removeprefix("p")),
        "run": int(run.removeprefix("r")),
        "datatype": datatype,
        "timestamp": timestamp,
    }


def _stringify_keys(obj):
    """Recursively coerce dict keys to strings.

    Required because Polars structs need string field names, but some metadata
    fields legitimately use integer keys — e.g. ``acs`` runs carry a
    ``sis_setups`` dict keyed by SIS number and then by source position.
    """
    if isinstance(obj, dict):
        return {str(k): _stringify_keys(v) for k, v in obj.items()}
    return obj


class LegendMetadataTables:
    """Polars DataFrame views over LEGEND metadata.

    Materializes and caches the dict-of-dict metadata structures into tabular
    form for SQL-like analysis. Time-dependent tables (``runinfo``,
    ``statuses``, ``channelmaps``) are concatenated across all known
    periods/runs.

    Needs the optional ``tables`` dependencies (``pip install
    'pylegendmeta[tables]'``).

    Examples
    --------
    >>> from legendmeta import LegendMetadata
    >>> from legendmeta.tables import LegendMetadataTables
    >>> lmeta = LegendMetadata()
    >>> tables = LegendMetadataTables(lmeta)
    >>> tables.runinfo
    """

    def __init__(self, lmeta):
        self._lmeta = lmeta

    @cached_property
    def runinfo(self) -> pl.DataFrame:
        _runinfo = _resolve_runinfo(self._lmeta)
        return pl.from_dicts(
            [
                {
                    "period": int(p.removeprefix("p")),
                    "run": int(r.removeprefix("r")),
                    "datatype": dt,
                    **_stringify_keys(info),  # acs runs, etc, have int-keyed sub-dicts
                }
                for p, runs in _runinfo.items()
                for r, datatypes in runs.items()
                for dt, info in datatypes.items()
            ],
            strict=False,
            infer_schema_length=None,
        )

    @cached_property
    def runlists(self) -> pl.DataFrame:
        """Named run selections (``valid``, ``0vbb``, ...) in long form.

        ``runlists.yaml`` nests each named list as
        ``{datatype: {period: [run specs]}}``, where a spec is a single run
        (``"r000"``) or an inclusive range (``"r000..r005"``). This flattens
        and expands those into one row per ``(runlist, period, run,
        datatype)``, matching the :attr:`runinfo` key columns so the two
        join directly (e.g. semi-join ``runinfo`` to keep only valid runs).
        """
        _runlists = self._lmeta.datasets.runlists
        return pl.from_dicts(
            [
                {
                    "runlist": listname,
                    "period": int(p.removeprefix("p")),
                    "run": int(run.removeprefix("r")),
                    "datatype": dt,
                }
                for listname, by_datatype in _runlists.items()
                for dt, by_period in by_datatype.items()
                for p, specs in by_period.items()
                for run in expand_runs(specs)
            ],
            strict=False,
            infer_schema_length=None,
        )

    @cached_property
    def ignored_daq_cycles(self) -> pl.DataFrame:
        """DAQ cycles excluded from processing, in long form.

        ``ignored_daq_cycles.yaml`` lists cycle keys under a few categories
        (``unprocessable``, ``removed``). Each key
        (``l200-p02-r008-cal-20230111T203016Z``) is split into its
        ``(experiment, period, run, datatype, timestamp)`` fields, with the
        raw string kept as ``key`` and the category as ``category``. Rows are
        at cycle granularity (one per ``timestamp``), finer than
        :attr:`runinfo`. The per-entry reasons live in YAML comments and so
        are not recoverable here.
        """
        _ignored = self._lmeta.datasets.ignored_daq_cycles
        return pl.from_dicts(
            [
                {"category": category, **_parse_cycle_key(key)}
                for category, keys in _ignored.items()
                for key in keys
            ],
            strict=False,
            infer_schema_length=None,
        )

    @cached_property
    def statuses(self) -> pl.DataFrame:
        """Per-(period, run, datatype, detector) analysis status DataFrame.

        Each row is resolved at its ``start_key`` with the row's ``datatype``
        as the validity category, so datatype-specific overlays (e.g. a
        ``cal``-only file) are applied.
        """

        statuses_on = _resolve_statuses_on(self._lmeta)
        dfs = []
        for row in self.runinfo.iter_rows(named=True):
            st = statuses_on(row["start_key"], category=row["datatype"])
            df = pl.from_dicts(
                [{"name": k, **_stringify_keys(v)} for k, v in st.items()],
                strict=False,
                infer_schema_length=None,
            )
            dfs.append(
                df.with_columns(
                    period=pl.lit(row["period"]),
                    run=pl.lit(row["run"]),
                    datatype=pl.lit(row["datatype"]),
                )
            )
        return pl.concat(dfs, how="diagonal_relaxed")

    @cached_property
    def channelmaps(self) -> AttrsDict:
        """Per-system channelmap DataFrames, accessible by attribute or key.

        Channel maps are NOT guaranteed constant within a period (e.g. in p18
        the SiPM DAQ mapping changed between the cal and phy runs of r000), so
        rows are keyed on ``(period, run, datatype)`` — one channel map per
        ``runinfo`` row, resolved at that row's ``start_key`` with the row's
        ``datatype`` as the validity category (so e.g. ``cal``-only overlays
        are applied), exactly like :attr:`statuses`.
        """
        by_system: dict[str, list[dict]] = {}
        for row in self.runinfo.iter_rows(named=True):
            chmap = self._lmeta.hardware.configuration.channelmaps.on(
                row["start_key"], category=row["datatype"]
            )
            for name, e in chmap.items():
                rawid = e.get("daq", {}).get("rawid")
                if rawid is None:
                    msg = (
                        f"missing rawid for {name} in period {row['period']} "
                        f"run {row['run']} ({row['datatype']}): daq={e.get('daq')!r}"
                    )
                    raise ValueError(msg)
                by_system.setdefault(e["system"], []).append(
                    {
                        **e,
                        "name": name,
                        "period": row["period"],
                        "run": row["run"],
                        "datatype": row["datatype"],
                        "rawid": rawid,
                    }
                )

        return AttrsDict(
            {
                sys: pl.from_dicts(entries, strict=False, infer_schema_length=None)
                for sys, entries in by_system.items()
            }
        )

    @cached_property
    def overwrites(self) -> AttrsDict:
        """Per-tier hand-tuned parameter overwrite DataFrames, accessible by
        attribute or key (``raw``, ``dsp``, ``hit``, ...).

        Built from the ``-overwrite`` files in ``dataprod/overrides``; the
        checked-in generated artifacts there (SVM hyperparameters, DPLMS
        filters, ANN models, ...) are not overwrites and are left out. Like
        :attr:`statuses`, each ``runinfo`` row is resolved at its
        ``start_key`` with its ``datatype`` as validity category, giving one
        row per ``(period, run, datatype, name)`` with the detector's merged
        overwrite fields as columns. Tiers with no overwrites are omitted.
        """
        overrides = self._lmeta.dataprod.overrides
        tiers = {
            d.name: overrides[d.name]
            for d in sorted(overrides.__path__.iterdir())
            if d.is_dir() and (d / "validity.yaml").is_file()
        }
        by_tier: dict[str, list[dict]] = {}
        for row in self.runinfo.iter_rows(named=True):
            for tier, db in tiers.items():
                ow = db.on(
                    row["start_key"],
                    pattern=_OVERWRITE_PATTERN,
                    category=row["datatype"],
                )
                by_tier.setdefault(tier, []).extend(
                    {
                        "name": name,
                        "period": row["period"],
                        "run": row["run"],
                        "datatype": row["datatype"],
                        **_stringify_keys(pars),
                    }
                    for name, pars in ow.items()
                )

        return AttrsDict(
            {
                tier: pl.from_dicts(entries, strict=False, infer_schema_length=None)
                for tier, entries in by_tier.items()
                if entries
            }
        )

    @cached_property
    def crystals(self) -> pl.DataFrame:
        return _textdb_to_df(self._lmeta.hardware.detectors.germanium.crystals)

    @cached_property
    def diodes(self) -> pl.DataFrame:
        return _textdb_to_df(self._lmeta.hardware.detectors.germanium.diodes)

    @cached_property
    def sipms(self) -> pl.DataFrame:
        return _textdb_to_df(self._lmeta.hardware.detectors.lar.sipms)

    @cached_property
    def fibers(self) -> pl.DataFrame:
        return _textdb_to_df(self._lmeta.hardware.detectors.lar.fibers)
