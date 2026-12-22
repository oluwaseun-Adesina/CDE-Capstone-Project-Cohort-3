"""Full-refresh extraction of the four Google Sheets trackers.

Every cell is read as the text Sheets displays (FORMATTED_VALUE), so a column
never mixes date serial numbers with strings. Typing happens in dbt.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

import gspread
import pyarrow as pa

from cdebite.aws import session
from cdebite.config import Settings
from cdebite.raw_writer import add_metadata, normalise_columns, write_parquet

log = logging.getLogger(__name__)


def rows_to_table(values: list[list[str]]) -> pa.Table:
    """Header row + data rows -> all-string Arrow table.

    Built positionally (not as a dict keyed by header) so two columns with the
    same header text are both kept; normalise_columns then renames the duplicate
    (email, email_1). Ragged rows are padded, fully blank rows dropped.
    """
    header, *rows = values
    width = len(header)
    rows = [(r + [""] * width)[:width] for r in rows if any(c.strip() for c in r)]
    arrays = [pa.array([r[i] for r in rows], type=pa.string()) for i in range(width)]
    names = [h or f"column_{i}" for i, h in enumerate(header)]
    return pa.Table.from_arrays(arrays, names=names)


def extract_sheet(entity: str, batch_id: str, settings: Settings) -> dict[str, Any]:
    sheet_id = settings.sheet_ids.get(entity)
    if not sheet_id:
        raise ValueError(f"Set SHEET_ID_{entity.upper()} in .env")

    client = gspread.service_account(filename=settings.google_sa_key_path)
    worksheet = client.open_by_key(sheet_id).get_worksheet(0)
    values = worksheet.get_all_values(value_render_option="FORMATTED_VALUE")
    if not values:
        raise ValueError(f"Sheet {entity} is empty")

    table = add_metadata(
        normalise_columns(rows_to_table(values)), batch_id, "google_sheets", entity
    )

    tgt = session(settings.target_aws_profile, settings.aws_region)
    load_date = datetime.now(UTC).date().isoformat()
    key = f"{settings.raw_prefix}/sheets/{entity}/load_date={load_date}/{batch_id}.parquet"
    write_parquet(tgt, settings.raw_bucket, key, table)
    log.info("sheets.%s: %d rows -> %s", entity, table.num_rows, key)
    return {"entity": entity, "key": key, "rows": table.num_rows}
