"""Orchestrate the Spark batch pipeline from raw CSVs through Gold analytics."""

from __future__ import annotations

import argparse
import importlib
import logging
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable


PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import SparkSession

from src.ingestion.ingest_observations import ingest_observations
from src.ingestion.ingest_temperatures import ingest_temperatures
from src.processing.bronze_to_silver_observations import transform_observations
from src.processing.bronze_to_silver_temperatures import transform_temperatures
from src.processing.compute_correlations import run_analytics
from src.processing.silver_to_gold import run_silver_to_gold


LOGGER = logging.getLogger(__name__)
RAW_OBSERVATIONS = PROJECT_ROOT / "data" / "raw" / "Parnassius_obs_cleaned.csv"
RAW_TEMPERATURES = PROJECT_ROOT / "data" / "raw" / "Romania_County_Monthly_Temperatures_2000_2026.csv"
BRONZE_OBSERVATIONS = PROJECT_ROOT / "data" / "bronze" / "observations"
BRONZE_TEMPERATURES = PROJECT_ROOT / "data" / "bronze" / "temperatures"
SILVER_OBSERVATIONS = PROJECT_ROOT / "data" / "silver" / "observations"
SILVER_TEMPERATURES = PROJECT_ROOT / "data" / "silver" / "temperatures"
GOLD_ROOT = PROJECT_ROOT / "data" / "gold"
GOLD_MONTHLY = GOLD_ROOT / "monthly_county_stats"
GOLD_CORRELATIONS = GOLD_ROOT / "correlations"
GOLD_TRENDS = GOLD_ROOT / "trends"
GOLD_SEASONAL = GOLD_ROOT / "seasonal_patterns"
GOLD_METADATA = GOLD_ROOT / "analytics_metadata.json"
COUNTY_MAPPING = PROJECT_ROOT / "config" / "county_mapping.json"


class OptionalStageSkipped(Exception):
    """Signal that an optional stage has not been implemented in this checkout."""


@dataclass(frozen=True)
class PipelineStage:
    """One pipeline step: its name, group, the action to run, its output paths (to tell if it is up to date) and its dependencies."""
    name: str
    group: str
    action: Callable[[], object]
    outputs: tuple[Path, ...]
    dependencies: tuple[str, ...] = ()


def parse_args() -> argparse.Namespace:
    """Read the command-line options (--stages, --force, --continue-on-error, --dry-run)."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--stages",
        choices=("all", "ingest", "bronze-to-silver", "silver-to-gold"),
        default="all",
        help="Pipeline stage group to run",
    )
    parser.add_argument("--force", action="store_true", help="Reprocess stages even when their outputs exist")
    parser.add_argument("--continue-on-error", action="store_true", help="Continue with independent stages after a failure")
    parser.add_argument("--dry-run", action="store_true", help="Run validations and metrics without writing outputs")
    return parser.parse_args()


def _load_mongodb_stage(spark: SparkSession, dry_run: bool = False) -> object:
    """Invoke the MongoDB batch loader with the pipeline's shared Spark session."""
    try:
        loader = importlib.import_module("src.storage.load_to_mongodb")
    except ModuleNotFoundError as error:
        if error.name == "src.storage.load_to_mongodb":
            raise OptionalStageSkipped("MongoDB batch loader module is not present in this deployment") from error
        raise
    entrypoint = getattr(loader, "run_load", None)
    if entrypoint is not None:
        # Share the pipeline's Spark session instead of starting a second one.
        return entrypoint(spark=spark, dry_run=dry_run)
    main = getattr(loader, "main", None)
    if main is None:
        raise RuntimeError("MongoDB batch loader must expose run_load() or main()")
    return main()


def build_stages(spark: SparkSession, dry_run: bool) -> list[PipelineStage]:
    """Build ordered stage definitions using one shared Spark session."""
    return [
        PipelineStage(
            "ingest-observations",
            "ingest",
            lambda: ingest_observations(spark, RAW_OBSERVATIONS, BRONZE_OBSERVATIONS, dry_run),
            (BRONZE_OBSERVATIONS,),
        ),
        PipelineStage(
            "ingest-temperatures",
            "ingest",
            lambda: ingest_temperatures(spark, RAW_TEMPERATURES, BRONZE_TEMPERATURES, dry_run),
            (BRONZE_TEMPERATURES,),
        ),
        PipelineStage(
            "silver-observations",
            "bronze-to-silver",
            lambda: transform_observations(
                BRONZE_OBSERVATIONS, SILVER_OBSERVATIONS, COUNTY_MAPPING, dry_run, spark
            ),
            (SILVER_OBSERVATIONS,),
            ("ingest-observations",),
        ),
        PipelineStage(
            "silver-temperatures",
            "bronze-to-silver",
            lambda: transform_temperatures(
                BRONZE_TEMPERATURES, SILVER_TEMPERATURES, COUNTY_MAPPING, dry_run, spark
            ),
            (SILVER_TEMPERATURES,),
            ("ingest-temperatures",),
        ),
        PipelineStage(
            "gold-monthly-statistics",
            "silver-to-gold",
            lambda: run_silver_to_gold(
                SILVER_OBSERVATIONS, SILVER_TEMPERATURES, GOLD_MONTHLY, dry_run, spark
            ),
            (GOLD_MONTHLY,),
            ("silver-observations", "silver-temperatures"),
        ),
        PipelineStage(
            "gold-analytics",
            "silver-to-gold",
            lambda: run_analytics(
                GOLD_MONTHLY,
                GOLD_CORRELATIONS,
                GOLD_TRENDS,
                GOLD_SEASONAL,
                GOLD_METADATA,
                dry_run,
                spark,
            ),
            (GOLD_CORRELATIONS, GOLD_TRENDS, GOLD_SEASONAL, GOLD_METADATA),
            ("gold-monthly-statistics",),
        ),
        PipelineStage(
            "gold-to-mongodb",
            "all",
            lambda: _load_mongodb_stage(spark, dry_run),
            (),
            ("gold-analytics",),
        ),
    ]


def _blocked_status(
    stage: PipelineStage,
    results: dict[str, str],
    by_name: dict[str, PipelineStage],
) -> str | None:
    """Return a BLOCKED status when a dependency failed or its outputs are unavailable."""
    failed = [
        dependency
        for dependency in stage.dependencies
        if results.get(dependency, "").startswith(("FAILED", "BLOCKED"))
    ]
    if failed:
        return f"BLOCKED (failed dependencies: {', '.join(failed)})"
    missing = [
        dependency
        for dependency in stage.dependencies
        if dependency not in results and not all(path.exists() for path in by_name[dependency].outputs)
    ]
    if missing:
        return f"BLOCKED (missing prerequisites: {', '.join(missing)})"
    return None


def _build_time(path: Path) -> float:
    """Return when an output was last completed; Spark marks finished directories with _SUCCESS."""
    marker = path / "_SUCCESS"
    return marker.stat().st_mtime if marker.exists() else path.stat().st_mtime


def _outputs_are_current(
    stage: PipelineStage,
    results: dict[str, str],
    by_name: dict[str, PipelineStage],
    force: bool,
    dry_run: bool,
) -> bool:
    """Tell whether existing outputs can be reused instead of rebuilding the stage.

    Outputs are stale when a dependency ran in this invocation or when any dependency
    output was completed after them, for example by an earlier ``--stages ingest`` run
    or by a run that failed before this stage wrote its outputs.
    """
    # Never reuse outputs on --force or --dry-run, and a stage without outputs (the MongoDB load) always runs.
    if force or dry_run or not stage.outputs:
        return False
    # A dependency was rebuilt in this run, so this stage's old output is stale.
    if any(results.get(dependency) == "SUCCESS" for dependency in stage.dependencies):
        return False
    if not all(path.exists() for path in stage.outputs):
        return False
    upstream = [path for dependency in stage.dependencies for path in by_name[dependency].outputs if path.exists()]
    # No upstream output to compare with, so the existing output is accepted.
    if not upstream:
        return True
    # Current only if the oldest output of this stage is not older than the newest upstream output.
    return min(_build_time(path) for path in stage.outputs) >= max(_build_time(path) for path in upstream)


def _execute_stage(
    stage: PipelineStage,
    results: dict[str, str],
    by_name: dict[str, PipelineStage],
    force: bool,
    dry_run: bool,
) -> str:
    """Run one stage, or explain why it was blocked or skipped, and return its status."""
    blocked = _blocked_status(stage, results, by_name)
    if blocked:
        LOGGER.warning("Skipping stage %s: %s", stage.name, blocked)
        return blocked
    if _outputs_are_current(stage, results, by_name, force, dry_run):
        LOGGER.info("Skipping stage %s because outputs already exist", stage.name)
        return "SKIPPED (outputs already exist; use --force to rebuild)"
    try:
        stage.action()
    except OptionalStageSkipped as error:
        LOGGER.warning("Stage %s skipped: %s", stage.name, error)
        return f"SKIPPED (optional stage: {error})"
    except Exception:
        LOGGER.exception("Stage %s failed", stage.name)
        return "FAILED"
    return "SUCCESS"


def _is_failure(status: str) -> bool:
    """Return True for a FAILED or BLOCKED stage status."""
    return status.startswith(("FAILED", "BLOCKED"))


def run_pipeline(
    spark: SparkSession,
    stages: str = "all",
    force: bool = False,
    continue_on_error: bool = False,
    dry_run: bool = False,
    definitions: list[PipelineStage] | None = None,
) -> dict[str, str]:
    """Run selected stages in dependency order and return a status per stage.

    A stage whose outputs already exist is skipped unless ``force`` is set or one of
    its dependencies was rebuilt in this run; otherwise downstream layers would keep
    serving data derived from the previous upstream version.
    """
    if definitions is None:
        definitions = build_stages(spark, dry_run)
    by_name = {stage.name: stage for stage in definitions}
    # The "all" group runs every stage, any other group only its own stages.
    selected = [stage for stage in definitions if stages == "all" or stage.group == stages]
    results: dict[str, str] = {}
    stop_after_failure = False
    pipeline_started = datetime.now(timezone.utc)
    LOGGER.info("Batch pipeline started at %s; stages=%s; force=%s", pipeline_started.isoformat(), stages, force)

    for stage in selected:
        if stop_after_failure:
            results[stage.name] = "SKIPPED (pipeline stopped after failure)"
            LOGGER.info("Stage %s not started: pipeline stopped after a failure", stage.name)
            continue
        started_at = datetime.now(timezone.utc)
        started = time.perf_counter()
        LOGGER.info("Stage %s started at %s", stage.name, started_at.isoformat())
        results[stage.name] = _execute_stage(stage, results, by_name, force, dry_run)
        LOGGER.info(
            "Stage %s ended at %s; duration=%.2fs; status=%s",
            stage.name,
            datetime.now(timezone.utc).isoformat(),
            time.perf_counter() - started,
            results[stage.name],
        )
        # Without --continue-on-error the first failure or block stops the remaining stages.
        if _is_failure(results[stage.name]) and not continue_on_error:
            stop_after_failure = True

    pipeline_ended = datetime.now(timezone.utc)
    LOGGER.info("Batch pipeline ended at %s", pipeline_ended.isoformat())
    LOGGER.info("Pipeline status summary:")
    for stage in selected:
        LOGGER.info("  %-26s %s", stage.name, results[stage.name])
    LOGGER.info("Pipeline duration: %.2fs", (pipeline_ended - pipeline_started).total_seconds())
    if any(_is_failure(status) for status in results.values()):
        LOGGER.error("Batch pipeline finished with failures")
    else:
        LOGGER.info("Batch pipeline finished successfully")
    return results


def main() -> None:
    """Run the selected stages in a Spark session and exit with status 1 if any stage failed or was blocked."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args()
    spark = SparkSession.builder.appName("Clouded Apollo batch pipeline").getOrCreate()
    try:
        statuses = run_pipeline(spark, args.stages, args.force, args.continue_on_error, args.dry_run)
        # A non-zero exit code lets scripts and the seed job detect a failed pipeline.
        if any(status.startswith(("FAILED", "BLOCKED")) for status in statuses.values()):
            sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
