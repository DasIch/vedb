"""PostgreSQL catalog queries used by client discovery tests."""

# Captured from PostgreSQL 18.7 statement logging. Only the relation name varies.
DRIVER = """SELECT typname AS name, oid, typarray AS array_oid,
    oid::regtype::text AS regtype, typdelim AS delimiter
FROM pg_type t WHERE t.oid = to_regtype($1) ORDER BY t.oid"""
DUMP = """SELECT c.oid
FROM pg_catalog.pg_class c
LEFT JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
WHERE c.relkind OPERATOR(pg_catalog.=) ANY (array['r', 'S', 'v', 'm', 'f', 'p'])
AND c.relname OPERATOR(pg_catalog.~) '^({})$' COLLATE pg_catalog.default
AND n.nspname OPERATOR(pg_catalog.~) '^(public)$' COLLATE pg_catalog.default"""


def information_schema_ids(conn):
    """PostgreSQL allocates information_schema OIDs during initdb."""
    from psycopg import pq

    def rows(sql):
        result = conn.exec_(sql.encode())
        assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
        return [tuple(result.get_value(i, j) for j in range(result.nfields))
                for i in range(result.ntuples)]

    ((schema,),) = rows("select oid from pg_namespace where nspname='information_schema'")
    types = dict(rows(f"select typname,oid from pg_type where typnamespace={int(schema)}"))
    relations = dict(rows(f"select relname,oid from pg_class where relnamespace={int(schema)}"))
    return schema, types, relations


def information_schema_mapping(db, pg):
    namespace, types, relations = information_schema_ids(db)
    reference, pg_types, pg_relations = information_schema_ids(pg)
    mapping = {namespace: reference}
    for actual, expected in [(types, pg_types), (relations, pg_relations)]:
        for name, oid in actual.items():
            assert oid not in mapping
            mapping[oid] = expected[name]
    return mapping
