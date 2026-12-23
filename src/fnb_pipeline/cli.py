"""Command-line entry point for generating data and running the F&B lakehouse."""

from __future__ import annotations

import argparse
import json
import logging
from collections.abc import Sequence

from fnb_pipeline.bronze import ingest_bronze
from fnb_pipeline.config import get_config
from fnb_pipeline.gold import build_gold
from fnb_pipeline.pipeline import run_lakehouse
from fnb_pipeline.silver import build_silver
from fnb_pipeline.spark import build_spark


def _add_generator_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--orders", type=int, default=50_000, help="Number of clean orders")
    parser.add_argument("--days", type=int, default=90, help="Number of calendar days")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    parser.add_argument("--start-date", default="2026-09-01", help="First order date (YYYY-MM-DD)")


def build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--data-dir",
        default=None,
        help="Data lake root (defaults to FNB_DATA_DIR or ./data)",
    )

    parser = argparse.ArgumentParser(
        prog="fnb-pipeline",
        description="Synthetic F&B POS generator + local PySpark medallion lakehouse.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    generate_parser = subparsers.add_parser(
        "generate", parents=[common], help="Generate raw POS CSV files"
    )
    _add_generator_args(generate_parser)

    bronze_parser = subparsers.add_parser(
        "bronze", parents=[common], help="Ingest raw CSVs into bronze Parquet"
    )
    bronze_parser.add_argument("--run-date", default=None, help="Ingestion date (YYYY-MM-DD)")

    subparsers.add_parser("silver", parents=[common], help="Build the silver layer")
    subparsers.add_parser("gold", parents=[common], help="Build the gold marts")

    run_parser = subparsers.add_parser(
        "run-all",
        parents=[common],
        help="Generate data (optional) and run bronze -> silver -> gold",
    )
    _add_generator_args(run_parser)
    run_parser.add_argument("--run-date", default=None, help="Bronze ingestion date (YYYY-MM-DD)")
    run_parser.add_argument(
        "--skip-generate",
        action="store_true",
        help="Reuse existing raw CSVs instead of regenerating them",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)
    logging.getLogger("org.apache.spark").setLevel(logging.WARNING)

    config = get_config()
    if args.data_dir:
        config = config.with_data_dir(args.data_dir)

    if args.command == "generate":
        from fnb_pipeline.generate import generate_raw_data

        summary = generate_raw_data(
            config.raw_dir,
            n_orders=args.orders,
            days=args.days,
            seed=args.seed,
            start_date=args.start_date,
        )
        print(json.dumps(summary.to_dict(), indent=2))
        return 0

    if args.command == "run-all":
        output: dict[str, object] = {"data_dir": str(config.data_dir)}
        if not args.skip_generate:
            from fnb_pipeline.generate import generate_raw_data

            generated = generate_raw_data(
                config.raw_dir,
                n_orders=args.orders,
                days=args.days,
                seed=args.seed,
                start_date=args.start_date,
            )
            output["generated"] = generated.to_dict()

        spark = build_spark()
        try:
            output["lakehouse"] = run_lakehouse(spark, config, run_date=args.run_date)
        finally:
            spark.stop()
        print(json.dumps(output, indent=2, default=str))
        return 0

    spark = build_spark()
    try:
        if args.command == "bronze":
            result: dict[str, object] = {
                "bronze": ingest_bronze(spark, config, run_date=args.run_date)
            }
        elif args.command == "silver":
            result = {"silver": build_silver(spark, config)}
        elif args.command == "gold":
            result = {"gold": build_gold(spark, config)}
        else:  # pragma: no cover - argparse enforces valid choices
            return 1
    finally:
        spark.stop()

    print(json.dumps({"data_dir": str(config.data_dir), **result}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
