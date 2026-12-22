from __future__ import annotations

import pyarrow as pa

from cdebite.raw_writer import (
    METADATA_COLUMNS,
    add_metadata,
    normalise_columns,
    safe_batch_id,
    snake_case,
)


def test_snake_case_handles_messy_headers() -> None:
    assert snake_case(" Order ID ") == "order_id"
    assert snake_case("placedAt") == "placed_at"
    assert snake_case("Refund Amount (€)") == "refund_amount"
    assert snake_case("") == "unnamed"


def test_duplicate_headers_stay_unique() -> None:
    table = pa.table({"Email": ["a"], "email ": ["b"]})
    assert normalise_columns(table).column_names == ["email", "email_1"]


def test_metadata_columns_added_and_values_untouched() -> None:
    table = pa.table({"email": ["  MiXeD@Example.COM "]})
    out = add_metadata(table, "run_1", "supabase", "users")
    assert set(METADATA_COLUMNS) <= set(out.column_names)
    assert out.column("email")[0].as_py() == "  MiXeD@Example.COM "  # raw stays raw


def test_batch_id_is_s3_safe() -> None:
    assert (
        safe_batch_id("scheduled__2026-12-13T00:00:00+00:00")
        == "scheduled__2026-12-13T00_00_00_00_00"
    )


def test_sheet_duplicate_headers_are_both_kept() -> None:
    from cdebite.extractors.sheets import rows_to_table

    table = normalise_columns(rows_to_table([["Email", "Email", ""], ["a@x.com", "b@x.com", "z"]]))
    assert table.column_names == ["email", "email_1", "column_2"]
    assert table.column("email_1")[0].as_py() == "b@x.com"  # second column not overwritten


def test_sheet_ragged_and_blank_rows() -> None:
    from cdebite.extractors.sheets import rows_to_table

    table = rows_to_table([["a", "b"], ["1"], ["", "  "], ["2", "3", "extra"]])
    assert table.num_rows == 2  # blank row dropped
    assert table.column("b").to_pylist() == ["", "3"]  # short row padded, long row trimmed
