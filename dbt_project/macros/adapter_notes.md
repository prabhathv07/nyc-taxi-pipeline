# Adapter compatibility notes

Existing staging/mart SQL was checked for DuckDB vs Snowflake compatibility:

- `date_trunc('hour', ts)`, `extract(hour from ts)`, `cast(x as double)`,
  `nullif`, `coalesce`, window `sum() over (...)`, and `timestamp '...'`
  literals work on both adapters, so staging and the four original marts
  need no rewrite.
- Unquoted identifiers fold to uppercase on Snowflake (`z.Borough` ->
  `BOROUGH`, `z.LocationID` -> `LOCATIONID`), matching how dbt seed creates
  the zone table there. Do not quote mixed-case identifiers.
- Date arithmetic differs, so the incremental mart branches on
  `target.type`: Snowflake `dateadd(day, -3, ...)` vs DuckDB interval math.
- `cluster_by` and merge incremental strategy are Snowflake-only config,
  applied conditionally so DuckDB dev keeps working.
