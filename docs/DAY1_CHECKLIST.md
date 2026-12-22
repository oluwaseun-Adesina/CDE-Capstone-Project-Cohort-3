# Discovery checklist

Status of what was confirmed before building. Record results in `docs/DISCOVERY.md`.

## Confirmed
- [x] AWS credentials work (default profile; region must be eu-central-1: `aws configure set region eu-central-1`)
- [x] **IAM role creation is denied** → internal stage design (see README §5)
- [x] S3 layout: `cdebite/app_events/` and `cdebite/driver_gps_pings/`, daily `year=/month=/day=` partitions, October 2026, 31 files each
- [x] `event_properties` is a JSON **string** → `try_parse_json` in staging
- [x] Supabase SSM secret is a single JSON object; connection works (session timezone UTC)

## Still to confirm
- [ ] **Which schema the Supabase tables are in** (none were found in `public`):
  ```bash
  python - <<'EOF'
  import sys, psycopg; sys.path.insert(0, "scripts/discovery")
  from check_supabase import get_conninfo
  with psycopg.connect(get_conninfo()) as c:
      for row in c.execute("""select table_schema, table_name, table_type
          from information_schema.tables
          where table_schema not in ('pg_catalog','information_schema') order by 1,2"""):
          print(row)
  EOF
  ```
  Then set `SUPABASE_SCHEMA` in `.env`. If the table names differ from `config.py` → `SUPABASE_TABLES`, update them there.
- [ ] Real column names of each Supabase table vs. the staging models (`stg_supabase__*.sql`)
- [ ] Real `order_status` values → the `accepted_values` test in `_staging.yml`
- [ ] Each copied sheet is shared with the service account; data is on the first tab
- [ ] Bucket creation works (`aws s3 mb s3://cdebite-permtest-$RANDOM`, then `aws s3 rb` it)
