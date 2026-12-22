-- Writes the .copy files in this directory, which are binary COPY output from Postgres 17.
-- Run from here: psql --set ON_ERROR_STOP=1 --file capture.sql
-- On a new server, the files come out the same. A second run there changes the OIDs of mood and code
-- in lists.copy.

CREATE TYPE pg_temp.mood AS ENUM ('calm', 'busy');
CREATE DOMAIN pg_temp.code AS varchar(10);

CREATE TEMP TABLE scalars (
  flag bool, small int2, medium int4, large int8, narrow float4, wide float8, payload bytea,
  label text, short_label varchar(10), padded char(4), identifier name, feeling pg_temp.mood,
  code pg_temp.code, document json, indexed jsonb, id uuid, moment time, duration interval
);
INSERT INTO scalars VALUES
  (
    true, -32768, 2147483647, -9223372036854775808, 1.5, 'NaN', '\x00ff',
    'naïve', 'short', 'ab', 'someone', 'busy',
    'A-1', '{"b": 1,  "a": 2}', '{"b": 1,  "a": 2}', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11',
    '23:59:59.999999', '1 year 2 months 3 days 04:05:06.000007'
  ),
  (
    false, 0, 0, 0, '-Infinity', -0.1, '',
    '', '', '', '', 'calm',
    '', 'null', '[]', '00000000-0000-0000-0000-000000000000',
    '00:00:00', '-1 month 2 days -00:00:00.000001'
  ),
  (
    null, null, null, null, null, null, null,
    null, null, null, null, null,
    null, null, null, null, null, null
  );
COPY scalars TO STDOUT (FORMAT binary) \g scalars.copy

COPY (
  SELECT value::date AS day, value::timestamp AS created, (value || '+00')::timestamptz AS updated
  FROM (
    VALUES ('0001-01-01 00:00:00'), ('1969-12-31 23:59:59.999999'), ('1999-12-31 23:59:59.999999'),
      ('2024-02-29 12:34:56.789012')
  ) AS instants (value)
) TO STDOUT (FORMAT binary) \g instants.copy

CREATE TEMP TABLE lists (
  counts int4[], labels text[], feelings pg_temp.mood[], codes pg_temp.code[],
  documents jsonb[], ids uuid[], prices numeric(12,2)[]
);
INSERT INTO lists VALUES
  (
    '{1,NULL,3}', '{a,NULL,""}', '{busy}', '{A-1}',
    ARRAY['{"a": 1}']::jsonb[], '{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}', '{1.25,NULL}'
  ),
  ('{}', '{}', '{}', '{}', '{}', '{}', '{}'),
  (null, null, null, null, null, null, null),
  ('{4}', '{b}', '{calm}', '{B-2}', ARRAY['[]']::jsonb[], '{NULL}', '{-0.01}');
COPY lists TO STDOUT (FORMAT binary) \g lists.copy

CREATE TEMP TABLE numerics (
  price numeric(12,2), digits_38 numeric(38,18), digits_50 numeric(50,10),
  digits_76 numeric(76,38), hundreds numeric(5,-2), millions numeric(3,-6),
  thousandths numeric(3,5), digits_100 numeric(100,50), digits_1000 numeric(1000,500),
  undeclared numeric
);
INSERT INTO numerics VALUES
  (
    9999999999.99, repeat('9', 20)::numeric + 0.000000000000000001,
    -(repeat('9', 40) || '.0123456789')::numeric, (repeat('9', 38) || '.' || repeat('9', 38))::numeric,
    9999900, 999000000, 0.00999, -(repeat('9', 26) || '.5')::numeric, 0.5,
    (repeat('9', 38) || '.' || repeat('9', 38))::numeric
  ),
  (0, 0, 0, 0, 0, 0, 0, 0, 0, -('0.' || repeat('0', 37) || '1')::numeric),
  (-0.05, 1, 10000, 0.0001, -100, -1000000, -0.00001, 1, -0.25, 1 + ('0.' || repeat('0', 60))::numeric);
COPY numerics TO STDOUT (FORMAT binary) \g numerics.copy

-- The tests pass these type modifiers for numerics.
SELECT attname, format_type(atttypid, atttypmod), atttypmod
FROM pg_attribute WHERE attrelid = 'numerics'::regclass AND attnum > 0 ORDER BY attnum;

-- Every value here is valid in Postgres and has no exact equivalent in Arrow.
COPY (
  SELECT
    'NaN'::numeric AS not_a_number,
    'Infinity'::numeric AS infinite_numeric,
    '-Infinity'::numeric AS negative_infinite_numeric,
    ('1' || repeat('0', 38))::numeric AS whole_digit_39,
    ('0.' || repeat('0', 38) || '1')::numeric AS fractional_digit_39,
    '1e65532'::numeric AS huge,
    '1e65536'::numeric AS huger,
    'infinity'::date AS infinite_day,
    '-infinity'::date AS negative_infinite_day,
    'infinity'::timestamp AS infinite_timestamp,
    '-infinity'::timestamptz AS negative_infinite_timestamp,
    '294276-12-31'::timestamp AS late_timestamp,
    '24:00:00'::time AS end_of_day,
    '3000000 hours'::interval AS long_interval,
    'infinity'::interval AS infinite_interval,
    '{{1,2},{3,4}}'::int4[] AS matrix
) TO STDOUT (FORMAT binary) \g unrepresentable.copy
