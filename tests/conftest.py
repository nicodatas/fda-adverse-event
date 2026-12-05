"""Shared fixtures for the fda-adverse-event test suite.

The notebooks are Databricks notebooks: importing them directly would execute
workspace-specific side effects (Spark sessions, volume reads, table DDL).
Each notebook source is parsed with `ast` and only the function definitions
the tests need are extracted and exec'd into a controlled namespace.
"""
import ast
import logging
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
NOTEBOOKS_DIR = REPO_ROOT / "notebooks"


def load_from_notebook(notebook_stem, functions=(), constants=()):
    """AST-extract `functions` and `constants` from a notebook source file.

    The extracted segments are compiled and exec'd into a namespace seeded
    with the modules the notebook functions depend on.
    """
    source = (NOTEBOOKS_DIR / f"{notebook_stem}.py").read_text()
    tree = ast.parse(source)
    wanted_functions = set(functions)
    wanted_constants = set(constants)
    segments = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in wanted_functions:
            segments.append(ast.get_source_segment(source, node))
            wanted_functions.discard(node.name)
        elif (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id in wanted_constants
        ):
            segments.append(ast.get_source_segment(source, node))
            wanted_constants.discard(node.targets[0].id)
    missing = wanted_functions | wanted_constants
    assert not missing, f"Not found in {notebook_stem}.py: {sorted(missing)}"

    namespace = _base_namespace()
    exec(compile(ast.parse("\n\n".join(segments)), f"<{notebook_stem}>", "exec"), namespace)
    return namespace


def _base_namespace():
    """Modules and objects the notebook functions depend on."""
    from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse

    namespace = {
        "logging": logging,
        "Path": Path,
        "logger": logging.getLogger("tests"),
        "urljoin": urljoin,
        "urlparse": urlparse,
        "parse_qsl": parse_qsl,
        "urlencode": urlencode,
        "urlunparse": urlunparse,
    }
    try:
        from pyspark.sql import functions as F
        from pyspark.sql.window import Window

        namespace["F"] = F
        namespace["Window"] = Window
    except ImportError:
        pass  # bronze-only tests run without pyspark installed
    return namespace


@pytest.fixture(scope="session")
def spark_session():
    try:
        import pyspark  # noqa: F401
        from delta import configure_spark_with_delta_pip
        from pyspark.sql import SparkSession
    except ImportError as e:
        pytest.skip(f"pyspark/delta not installed: {e}")

    import tempfile

    warehouse = tempfile.mkdtemp(prefix="fda_tests_warehouse_")
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("fda-adverse-event-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.ui.enabled", "false")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", warehouse)
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


# ---------------------------------------------------------------------------
# Notebook namespaces under test
# ---------------------------------------------------------------------------
@pytest.fixture
def bronze():
    """Bronze helpers (URL hygiene for logged API links)."""
    return load_from_notebook("01_bronze_ingest", ("clean_url",))


SILVER_FUNCTIONS = (
    "fda_date",
    "yes_no_flag",
    "duplicate_key_groups",
)


@pytest.fixture
def silver():
    return load_from_notebook("02_silver_transform", SILVER_FUNCTIONS)


GOLD_FUNCTIONS = (
    "build_reports_summary",
    "build_reports_by_country",
    "build_top_drugs",
    "build_top_reactions",
    "build_drug_reaction_pairs",
    "validate_gold_grain",
)


@pytest.fixture
def gold():
    return load_from_notebook("03_gold_aggregate", GOLD_FUNCTIONS)
