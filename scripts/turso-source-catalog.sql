-- Inspect only catalog metadata from a disposable PostgreSQL schema.
-- This is a migration inventory, not an assertion that the runtime is portable.
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
WITH tables AS (
    SELECT c.oid, n.nspname, c.relname
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p')
), cols AS (
    SELECT t.oid, a.attnum, a.attname, format_type(a.atttypid, a.atttypmod) AS type,
           a.attnotnull, a.attidentity, a.attgenerated,
           pg_get_expr(d.adbin, d.adrelid) AS default_expression
    FROM tables t JOIN pg_attribute a ON a.attrelid = t.oid
    LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
    WHERE a.attnum > 0 AND NOT a.attisdropped
), constraints AS (
    SELECT t.oid, k.conname, k.contype, pg_get_constraintdef(k.oid) AS definition,
           k.condeferrable, k.condeferred
    FROM tables t JOIN pg_constraint k ON k.conrelid = t.oid
), indexes AS (
    SELECT t.oid, i.indexrelid, ic.relname, am.amname,
           i.indisunique, i.indisprimary, i.indisvalid,
           i.indpred IS NOT NULL AS partial, i.indexprs IS NOT NULL AS expression,
           pg_get_indexdef(i.indexrelid) AS definition
    FROM tables t JOIN pg_index i ON i.indrelid = t.oid
    JOIN pg_class ic ON ic.oid = i.indexrelid JOIN pg_am am ON am.oid = ic.relam
), views AS (
    SELECT c.relname, pg_get_viewdef(c.oid, true) AS definition
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'public' AND c.relkind IN ('v', 'm')
)
SELECT jsonb_pretty(jsonb_build_object(
    'format', 1,
    'tables', coalesce((SELECT jsonb_agg(jsonb_build_object(
        'name', t.relname,
        'columns', (SELECT jsonb_agg(to_jsonb(c) - 'oid' ORDER BY c.attnum) FROM cols c WHERE c.oid=t.oid),
        'constraints', coalesce((SELECT jsonb_agg(to_jsonb(k) - 'oid' ORDER BY k.conname) FROM constraints k WHERE k.oid=t.oid), '[]'::jsonb),
        'indexes', coalesce((SELECT jsonb_agg(to_jsonb(i) - 'oid' - 'indexrelid' ORDER BY i.relname) FROM indexes i WHERE i.oid=t.oid), '[]'::jsonb)
    ) ORDER BY t.relname) FROM tables t), '[]'::jsonb),
    'views', coalesce((SELECT jsonb_agg(to_jsonb(v) ORDER BY v.relname) FROM views v), '[]'::jsonb),
    'summary', jsonb_build_object(
        'tables', (SELECT count(*) FROM tables),
        'tables_without_pk', (SELECT count(*) FROM tables t WHERE NOT EXISTS (SELECT 1 FROM constraints k WHERE k.oid=t.oid AND k.contype='p')),
        'sequence_or_identity_columns', (SELECT count(*) FROM cols WHERE attidentity <> '' OR default_expression LIKE 'nextval(%'),
        'generated_columns', (SELECT count(*) FROM cols WHERE attgenerated <> ''),
        'foreign_keys', (SELECT count(*) FROM constraints WHERE contype='f'),
        'unique_constraints', (SELECT count(*) FROM constraints WHERE contype='u'),
        'check_constraints', (SELECT count(*) FROM constraints WHERE contype='c'),
        'non_primary_indexes', (SELECT count(*) FROM indexes WHERE NOT indisprimary),
        'partial_indexes', (SELECT count(*) FROM indexes WHERE partial),
        'expression_indexes', (SELECT count(*) FROM indexes WHERE expression),
        'views', (SELECT count(*) FROM views),
        'vector_columns', (SELECT count(*) FROM cols WHERE type LIKE 'vector(%' OR type LIKE 'halfvec(%')
    )
));
COMMIT;
