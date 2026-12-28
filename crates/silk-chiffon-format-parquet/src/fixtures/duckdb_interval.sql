-- Writes duckdb_interval.parquet with DuckDB 2.0.1.
-- Run from this directory: duckdb -c ".read duckdb_interval.sql"

COPY (
  SELECT * FROM (VALUES
    (1, INTERVAL '14 months 3 days 4.005 seconds'),
    (2, INTERVAL '2 days'),
    (3, NULL),
    (4, INTERVAL '1 year')
  ) AS t(id, span) ORDER BY id
) TO 'duckdb_interval.parquet' (FORMAT parquet);
