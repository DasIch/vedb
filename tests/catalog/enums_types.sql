SELECT t.oid AS oid, t.typname AS name, t.typelem AS element,
    t.typbasetype AS parentoid, t.typtypmod as modifiers, t.typcategory as category,
    e.values as enum_values
  FROM pg_catalog.pg_type t
  JOIN pg_catalog.pg_namespace n ON (t.typnamespace = n.oid)
  LEFT JOIN (SELECT t.enumtypid as id, array_agg(t.enumlabel) as values
    FROM pg_catalog.pg_enum t GROUP BY id) e ON (t.oid = e.id)
  WHERE n.nspname != 'pg_toast'
