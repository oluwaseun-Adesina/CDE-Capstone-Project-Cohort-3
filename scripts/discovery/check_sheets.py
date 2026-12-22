"""Discovery: can the service account read all four sheets?

Sheet IDs are read from the SHEET_ID_* variables in .env:
    set -a && source .env && set +a
    python scripts/discovery/check_sheets.py
"""

import os

import gspread

ENTITIES = ["promo_campaigns", "courier_shifts", "restaurant_contracts", "support_tickets"]
KEY_FILE = "secrets/google_service_account.json"

client = gspread.service_account(filename=KEY_FILE)
import json  # noqa: E402

with open(KEY_FILE) as f:
    print("Service account:", json.load(f)["client_email"])

for name in ENTITIES:
    sheet_id = os.getenv(f"SHEET_ID_{name.upper()}")
    if not sheet_id:
        print(f"\n=== {name}: SHEET_ID_{name.upper()} is not set in .env")
        continue
    try:
        book = client.open_by_key(sheet_id)
    except Exception as err:  # most often: the sheet isn't shared with the service account
        print(f"\n=== {name}: FAILED -> {type(err).__name__}: {err}")
        continue
    tabs = book.worksheets()
    values = tabs[0].get_all_values()
    print(f"\n=== {name}: '{book.title}'")
    print(f"  tabs: {[t.title for t in tabs]}")
    print(f"  header: {values[0] if values else '(empty)'}")
    print(f"  data rows: {len(values) - 1}")
    for row in values[1:3]:
        print(f"  sample: {row}")
