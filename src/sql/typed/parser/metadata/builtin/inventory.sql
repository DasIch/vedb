-- Run from this directory on a clean PostgreSQL 18 database with
-- psql -X -v ON_ERROR_STOP=1 -f inventory.sql
-- Include wire types, their arrays, and the pseudo-types in routine signatures.
BEGIN;
CREATE TEMP VIEW relations AS SELECT * FROM pg_class WHERE oid IN
(1247,1249,1255,1259,1261,1262,2604,2605,2609,2615,2617,3456,3501,3541,6104,
 2224,2601,2606,2608,2610,2611,2616,2662,3079,3350,12000,12048,12073,12226,12261,13787,13820,13902,13916);
\copy (SELECT attrelid,attname,attnum,attnotnull,atttypid,attcollation,attndims,attlen,atttypmod FROM pg_attribute WHERE attrelid IN (SELECT oid FROM relations) AND attnum>0 ORDER BY attrelid,attnum) TO attributes.tsv
\copy (SELECT word FROM pg_get_keywords() WHERE catcode <> 'U' ORDER BY word COLLATE "C") TO quoted_keywords.tsv
CREATE TEMP VIEW inventory AS
SELECT * FROM pg_type WHERE oid IN
(16,17,18,19,20,21,22,23,24,25,26,28,30,114,700,869,1043,1114,1184,1700,2205,2206,
 2249,2275,2276,2277,2281,2283,2776,3220,5077,5078,194,13713,13716,13718,13726) OR oid IN (SELECT reltype FROM relations);
CREATE TEMP VIEW types AS
SELECT * FROM inventory UNION ALL
SELECT * FROM pg_type WHERE oid IN (SELECT typarray FROM inventory);

CREATE TEMP VIEW operators AS
SELECT * FROM pg_operator
WHERE oprnamespace = 11 AND oprname IN ('=', '<>', '<', '<=', '>', '>=', '+', '-', '*', '/', '%', '||', '~~', '!~~')
  AND oprleft IN (0,16,17,19,20,21,23,25,26,1114,1184,1700)
  AND oprright IN (16,17,19,20,21,23,25,26,1114,1184,1700)
  AND oprresult IN (SELECT oid FROM types);
CREATE TEMP VIEW casts AS
SELECT * FROM pg_cast
WHERE castsource IN (SELECT oid FROM inventory)
  AND casttarget IN (SELECT oid FROM inventory)
  AND 700 NOT IN (castsource,casttarget);

CREATE TEMP VIEW routines AS
SELECT * FROM pg_proc p WHERE oid IN (
    SELECT unnest(ARRAY[typinput,typoutput,typreceive,typsend,typmodin,typmodout]) FROM types
    UNION SELECT oprcode FROM operators
    UNION SELECT castfunc FROM casts
) OR (pronamespace = 11 AND proname IN
 ('version','current_database','current_schema','pg_is_in_recovery','pg_table_is_visible',
 'pg_type_is_visible','format_type','to_regtype','array_position','array_agg','bool_and',
 'current_schemas','array_upper','array_lower','nextval','currval','pg_has_role','has_database_privilege',
 'min','abs','sum','count','round','generate_series','generate_subscripts','unnest','json_build_object')
 AND prorettype IN (SELECT oid FROM types WHERE oid <> 700)
 AND NOT EXISTS (SELECT FROM unnest(proargtypes) a WHERE a NOT IN (SELECT oid FROM types)));

-- Preserve both wire representations of regproc, including ambiguous names.
CREATE FUNCTION pg_temp.r(regproc) RETURNS text LANGUAGE sql
AS $$ SELECT $1::oid::text || ':' || $1::text $$;

\copy (SELECT oid,typname,typarray,typdelim,typrelid,typnamespace,typowner,typlen,typbyval,typtype,typcategory,typispreferred,typisdefined,typelem,pg_temp.r(typinput),pg_temp.r(typoutput),pg_temp.r(typreceive),pg_temp.r(typsend),pg_temp.r(typmodin),pg_temp.r(typmodout),typalign,typstorage,typnotnull,typbasetype,typtypmod,typndims,typcollation,typdefault,format_type(oid,null) FROM types ORDER BY oid) TO types.tsv
\copy (SELECT oid,proname,pronamespace,proowner,prolang,procost,prorows,provariadic,prokind,prosecdef,proleakproof,proisstrict,proretset,provolatile,proparallel,pronargs,pronargdefaults,proargtypes,prorettype,p.oid::regproc::text,EXISTS (SELECT FROM pg_proc q WHERE q.pronamespace=p.pronamespace AND q.proname=p.proname AND q.oid<>p.oid) FROM routines p ORDER BY p.oid) TO routines.tsv
\copy (SELECT oid,oprname,oprnamespace,oprowner,oprkind,oprcanmerge,oprcanhash,oprleft,oprright,oprresult,oprcom,oprnegate,pg_temp.r(oprcode) FROM operators ORDER BY oid) TO operators.tsv
\copy (SELECT oid,castsource,casttarget,castfunc,castcontext,castmethod FROM casts ORDER BY oid) TO casts.tsv
\copy (SELECT oid,collname,collnamespace,collowner,collprovider,collisdeterministic,collencoding,collcollate,collctype,colllocale,collicurules,collversion FROM pg_collation WHERE oid IN (100,950,951) ORDER BY oid) TO collations.tsv
SELECT DISTINCT x::regtype FROM routines, unnest(proargtypes::oid[] || prorettype) x WHERE x NOT IN (SELECT oid FROM types);
ROLLBACK;
