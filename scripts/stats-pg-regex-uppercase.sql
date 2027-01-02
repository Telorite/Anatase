-- Synthetic Unicode scalars only, complement stats-pg-lexical-profile.sql.
-- PG REG_ICASE literal characters use directional lower/upper scalar sets.
SET statement_timeout = '60s';
COPY (
  SELECT cp, ascii(upper(scalar)), char_length(upper(scalar))
  FROM (SELECT cp,chr(cp) AS scalar FROM generate_series(1,1114111) g(cp)
        WHERE cp NOT BETWEEN 55296 AND 57343) s
  ORDER BY cp
) TO STDOUT WITH (FORMAT text);
