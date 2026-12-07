from __future__ import annotations

import polars as pl
import pytest

import cbr_data_access.aggregate as aggregate_module
from cbr_data_access.aggregate import (
    _COHORT_MAPPINGS_SQL,
    StackedParquet,
    _coerce_wide_numerics,
    _fetch_cohort_names,
    _finalize_dataset_frames,
    _long_sql_for,
    _pivot_one_dataset,
    _resolve_cohort_id,
    write_stacked_parquet,
)

_COHORT_NAMES = {101: "SANSCOG", 102: "TLSA"}


def test_cohort_mappings_sql_selects_every_active_cohort() -> None:
    assert "FROM cohort_mappings" in _COHORT_MAPPINGS_SQL
    assert "is_active" in _COHORT_MAPPINGS_SQL
    # Any organization's cohorts are exportable; the registry is scoped by the
    # access request, not by an SDK-side org filter.
    assert "org_name" not in _COHORT_MAPPINGS_SQL


def test_fetch_cohort_names_reads_the_registry_through_the_client() -> None:
    class FakeClient:
        def query(self, sql: str, *, dataframe: str) -> pl.DataFrame:
            assert dataframe == "polars"
            assert "cohort_mappings" in sql
            return pl.DataFrame({"cohort_id": [101, 102], "cohort_name": ["SANSCOG", "TLSA"]})

    assert _fetch_cohort_names(FakeClient()) == _COHORT_NAMES


def test_fetch_cohort_names_wraps_query_failures() -> None:
    class FailingClient:
        def query(self, sql: str, *, dataframe: str) -> pl.DataFrame:
            raise RuntimeError("relation does not exist")

    with pytest.raises(RuntimeError, match="cohort_mappings"):
        _fetch_cohort_names(FailingClient())


def test_resolve_cohort_id_accepts_ids_id_strings_and_registry_names() -> None:
    assert _resolve_cohort_id(101, _COHORT_NAMES) == 101
    assert _resolve_cohort_id("102", _COHORT_NAMES) == 102
    assert _resolve_cohort_id("SANSCOG", _COHORT_NAMES) == 101
    assert _resolve_cohort_id("TLSA", _COHORT_NAMES) == 102
    with pytest.raises(ValueError, match="Unknown cohort name"):
        _resolve_cohort_id("Gryffindor", _COHORT_NAMES)


def test_long_sql_uses_canonical_typed_value_columns() -> None:
    sql = " ".join(_long_sql_for(101).split())

    assert "m.value_as_number::text AS field_value" in sql
    assert "o.value_as_string AS field_value" in sql
    assert "COALESCE(m.value_source_value" not in sql
    assert "COALESCE(o.value_source_value" not in sql


def test_long_sql_defaults_to_source_field_name_with_description_fallback() -> None:
    sql = " ".join(_long_sql_for(101).split())

    expression = "COALESCE(NULLIF(source_field_name, ''), source_field_description)"
    assert f"{expression} AS field_label" in sql
    assert f"AND {expression} IS NOT NULL" in sql


def test_long_sql_can_prefer_source_field_description() -> None:
    sql = " ".join(_long_sql_for(101, "source_field_description").split())

    expression = "COALESCE(NULLIF(source_field_description, ''), source_field_name)"
    assert f"{expression} AS field_label" in sql
    assert f"AND {expression} IS NOT NULL" in sql


def test_long_sql_rejects_unknown_source_field() -> None:
    with pytest.raises(ValueError, match="source_field must be one of"):
        _long_sql_for(101, "unsafe_column")  # type: ignore[arg-type]


def test_coerce_wide_numerics_casts_only_lossless_fields() -> None:
    frame = pl.DataFrame(
        {
            "Barcode": ["001", "002", "003", "004"],
            "numeric": ["1", "-2.5", "1e3", None],
            "mixed": ["1", "Unknown", None, "3"],
            "blank": ["1", "", None, "3"],
            "empty": pl.Series([None, None, None, None], dtype=pl.String),
        }
    )

    result = _coerce_wide_numerics(frame, ["Barcode"])

    assert result.schema["Barcode"] == pl.String
    assert result.schema["numeric"] == pl.Float64
    assert result["numeric"].to_list() == [1.0, -2.5, 1000.0, None]
    assert result.schema["mixed"] == pl.String
    assert result["mixed"].to_list() == ["1", "Unknown", None, "3"]
    assert result.schema["blank"] == pl.String
    assert result.schema["empty"] == pl.String


def test_finalize_infers_after_all_cohorts_are_merged() -> None:
    datasets = {
        "Clinical": pl.DataFrame(
            {
                "Cohort": ["SANSCOG", "TLSA"],
                "Barcode": ["A", "B"],
                "Visit": ["V1", "V1"],
                "numeric_all_cohorts": ["1", "2.5"],
                "mixed_across_cohorts": ["1", "Unknown"],
            }
        )
    }
    index_cols = ["Cohort", "Barcode", "Visit"]

    result = _finalize_dataset_frames(datasets, index_cols)["Clinical"]

    assert result.schema["numeric_all_cohorts"] == pl.Float64
    assert result.schema["mixed_across_cohorts"] == pl.String
    assert result["Cohort"].to_list() == ["SANSCOG", "TLSA"]


def test_pivot_one_dataset_dedupes_and_keeps_string_identity_columns() -> None:
    long = pl.LazyFrame(
        {
            "Cohort": ["SANSCOG", "SANSCOG", "SANSCOG", "SANSCOG", "TLSA", "SANSCOG"],
            "Barcode": ["A", "A", "A", "B", "A", None],
            "Visit": ["V1", "V1", "V1", "V1", "V1", "V1"],
            "Age_at_Visit": [70, 70, 70, 65, 80, 60],
            "dataset": ["Clinical", "Clinical", "Clinical", "Clinical", "Clinical", "Other"],
            "field_name": ["bmi", "bmi", "mmse", "bmi", "bmi", "bmi"],
            "field_value": ["21.5", "21.5", "28", "30", "19", "99"],
        }
    )
    index_cols = ["Cohort", "Barcode", "Visit", "Age_at_Visit"]

    result = _pivot_one_dataset(
        long, index_cols, dataset_value="Clinical", name="Clinical", report=lambda _: None
    ).sort("Cohort", "Barcode")

    assert result.columns == [*index_cols, "bmi", "mmse"]
    assert result.schema["Cohort"] == pl.String
    assert result.schema["Barcode"] == pl.String
    assert result.schema["Age_at_Visit"] == pl.Int64
    assert result.rows() == [
        ("SANSCOG", "A", "V1", 70, "21.5", "28"),
        ("SANSCOG", "B", "V1", 65, "30", None),
        ("TLSA", "A", "V1", 80, "19", None),
    ]


def _stacked_reference(datasets: dict[str, pl.DataFrame]) -> pl.DataFrame:
    """The in-memory way: concat everything, reorder columns, sort."""
    stacked = pl.concat(
        [f.with_columns(pl.lit(n).alias("dataset")) for n, f in sorted(datasets.items())],
        how="diagonal_relaxed",
    )
    lead = ["dataset"] + [c for c in ("Cohort", "Barcode", "Visit") if c in stacked.columns]
    ordered = stacked.select(lead + sorted(c for c in stacked.columns if c not in lead))
    return ordered.sort(["dataset", "Cohort", "Barcode", "Visit"], maintain_order=True)


def _two_datasets() -> dict[str, pl.DataFrame]:
    return {
        "Spirometry": pl.DataFrame(
            {
                "Cohort": ["TLSA", "SANSCOG", "SANSCOG"],
                "Barcode": ["B", "C", "A"],
                "Visit": ["V1", "V1", "V2"],
                "fev1": [2.5, None, 3.1],
                "shared": ["x", "y", None],
            }
        ),
        "Audiometry": pl.DataFrame(
            {
                "Cohort": ["SANSCOG", "SANSCOG"],
                "Barcode": ["B", "A"],
                "Visit": ["V1", "V1"],
                "left_ear": ["10", "20"],
                "shared": [1.0, 2.0],  # a String elsewhere: relaxed to String
            }
        ),
    }


def test_write_stacked_parquet_matches_the_in_memory_stack(tmp_path) -> None:
    datasets = _two_datasets()
    out = tmp_path / "result.parquet"

    summary = write_stacked_parquet(datasets, out)

    written = pl.read_parquet(out)
    expected = _stacked_reference(datasets)
    assert written.columns == [
        "dataset",
        "Cohort",
        "Barcode",
        "Visit",
        "fev1",
        "left_ear",
        "shared",
    ]
    assert written.schema == expected.schema
    assert written.rows() == expected.rows()
    assert written["dataset"].to_list()[:2] == ["Audiometry", "Audiometry"]
    assert summary == StackedParquet(path=str(out), rows=5, columns=7, datasets=2)
    assert set(datasets) == {"Spirometry", "Audiometry"}  # input left alone
    assert [p.name for p in tmp_path.iterdir()] == ["result.parquet"]  # parts removed


def test_write_stacked_parquet_unsorted_keeps_dataset_then_input_order(tmp_path) -> None:
    out = tmp_path / "result.parquet"

    write_stacked_parquet(_two_datasets(), out, sort=False)

    assert pl.read_parquet(out).select("dataset", "Barcode").rows() == [
        ("Audiometry", "B"),
        ("Audiometry", "A"),
        ("Spirometry", "B"),
        ("Spirometry", "C"),
        ("Spirometry", "A"),
    ]


def test_write_stacked_parquet_rejects_a_clashing_dataset_column(tmp_path) -> None:
    datasets = {"Spirometry": pl.DataFrame({"Barcode": ["A"], "dataset": ["oops"]})}

    with pytest.raises(ValueError, match="already has a 'dataset' column"):
        write_stacked_parquet(datasets, tmp_path / "result.parquet")
    assert list(tmp_path.iterdir()) == []

    with pytest.raises(ValueError, match="No datasets"):
        write_stacked_parquet({}, tmp_path / "result.parquet")


def test_aggregate_to_parquet_writes_what_aggregate_returns(tmp_path, monkeypatch) -> None:
    datasets = _two_datasets()
    calls = []

    def fake_aggregate(client, cohort, **kwargs):
        calls.append((client, cohort, kwargs["source_field"]))
        return datasets

    monkeypatch.setattr(aggregate_module, "aggregate", fake_aggregate)
    messages: list[str] = []
    out = tmp_path / "result.parquet"

    summary = aggregate_module.aggregate_to_parquet(
        "client",
        out,
        101,
        source_field="source_field_description",
        compression="snappy",
        progress=messages.append,
    )

    assert calls == [("client", 101, "source_field_description")]
    assert summary.rows == 5 and summary.columns == 7
    assert pl.read_parquet(out).rows() == _stacked_reference(_two_datasets()).rows()
    assert datasets == {}  # each frame was released once written
    assert any(m.startswith("aggregate parquet write done") for m in messages)
