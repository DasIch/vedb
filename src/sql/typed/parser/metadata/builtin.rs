//! PostgreSQL 18 bootstrap identities for the supported catalog surface.
//! inventory.sql generates these immutable tables, independent of user storage.
use super::*;
use Scalar::{Bool, Integer, Null, Registered, Text};
use std::sync::OnceLock;

struct AttributeLayout {
    number: i64,
    required: bool,
    ty: i64,
    collation: i64,
    dimensions: i64,
    length: i64,
    modifier: i64,
}
type Attributes = std::collections::BTreeMap<(i64, &'static str), AttributeLayout>;

impl Source {
    pub(super) fn inventory_fields(self) -> &'static [(&'static str, Type)] {
        use Type::*;
        match self {
            Self::Types => &[
                ("oid", Oid),
                ("typname", Name),
                ("typarray", Oid),
                ("typdelim", Char),
                ("typrelid", Oid),
                ("typnamespace", Oid),
                ("typowner", Oid),
                ("typlen", Int2),
                ("typbyval", Bool),
                ("typtype", Char),
                ("typcategory", Char),
                ("typispreferred", Bool),
                ("typisdefined", Bool),
                ("typelem", Oid),
                ("typinput", Regproc),
                ("typoutput", Regproc),
                ("typreceive", Regproc),
                ("typsend", Regproc),
                ("typmodin", Regproc),
                ("typmodout", Regproc),
                ("typalign", Char),
                ("typstorage", Char),
                ("typnotnull", Bool),
                ("typbasetype", Oid),
                ("typtypmod", Int4),
                ("typndims", Int4),
                ("typcollation", Oid),
                ("typdefault", Text),
            ],
            Self::Routines => &[
                ("oid", Oid),
                ("proname", Name),
                ("pronamespace", Oid),
                ("proowner", Oid),
                ("prolang", Oid),
                ("procost", Float4),
                ("prorows", Float4),
                ("provariadic", Oid),
                ("prokind", Char),
                ("prosecdef", Bool),
                ("proleakproof", Bool),
                ("proisstrict", Bool),
                ("proretset", Bool),
                ("provolatile", Char),
                ("proparallel", Char),
                ("pronargs", Int2),
                ("pronargdefaults", Int2),
                ("proargtypes", OidVector),
                ("prorettype", Oid),
            ],
            Self::Operators => &[
                ("oid", Oid),
                ("oprname", Name),
                ("oprnamespace", Oid),
                ("oprowner", Oid),
                ("oprkind", Char),
                ("oprcanmerge", Bool),
                ("oprcanhash", Bool),
                ("oprleft", Oid),
                ("oprright", Oid),
                ("oprresult", Oid),
                ("oprcom", Oid),
                ("oprnegate", Oid),
                ("oprcode", Regproc),
            ],
            Self::Casts => &[
                ("oid", Oid),
                ("castsource", Oid),
                ("casttarget", Oid),
                ("castfunc", Oid),
                ("castcontext", Char),
                ("castmethod", Char),
            ],
            Self::Collations => &[
                ("oid", Oid),
                ("collname", Name),
                ("collnamespace", Oid),
                ("collowner", Oid),
                ("collprovider", Char),
                ("collisdeterministic", Bool),
                ("collencoding", Int4),
                ("collcollate", Text),
                ("collctype", Text),
                ("colllocale", Text),
                ("collicurules", Text),
                ("collversion", Text),
            ],
            Self::Extensions => &[
                ("oid", Oid),
                ("extname", Name),
                ("extowner", Oid),
                ("extnamespace", Oid),
                ("extrelocatable", Bool),
                ("extversion", Text),
                ("extconfig", OidArray),
                ("extcondition", TextArray),
            ],
            Self::Enums => &[
                ("oid", Oid),
                ("enumtypid", Oid),
                ("enumsortorder", Float4),
                ("enumlabel", Name),
            ],
            Self::Ranges => &[
                ("rngtypid", Oid),
                ("rngsubtype", Oid),
                ("rngmultitypid", Oid),
                ("rngcollation", Oid),
                ("rngsubopc", Oid),
                ("rngcanonical", Regproc),
                ("rngsubdiff", Regproc),
            ],
            _ => unreachable!(),
        }
    }

    // PostgreSQL 18 bootstrap identities. Keep sorted by relation OID for joins.
    fn relations() -> impl Iterator<Item = (Option<Self>, &'static str, i64, i64, i64, &'static str)>
    {
        use Source::*;
        [
            (Some(Types), "pg_type", 1247, 11, 71, "r"),
            (Some(Attribute), "pg_attribute", 1249, 11, 75, "r"),
            (Some(Routines), "pg_proc", 1255, 11, 81, "r"),
            (Some(Class), "pg_class", 1259, 11, 83, "r"),
            (Some(Members), "pg_auth_members", 1261, 11, 2843, "r"),
            (Some(Databases), "pg_database", 1262, 11, 1248, "r"),
            (Some(Sequence), "pg_sequence", 2224, 11, 10105, "r"),
            (Some(Methods), "pg_am", 2601, 11, 10015, "r"),
            (Some(AttrDef), "pg_attrdef", 2604, 11, 10001, "r"),
            (Some(Casts), "pg_cast", 2605, 11, 10043, "r"),
            (Some(Constraints), "pg_constraint", 2606, 11, 10003, "r"),
            (Some(Dependencies), "pg_depend", 2608, 11, 10051, "r"),
            (Some(Description), "pg_description", 2609, 11, 10041, "r"),
            (Some(Indexes), "pg_index", 2610, 11, 10007, "r"),
            (Some(Inherits), "pg_inherits", 2611, 11, 10005, "r"),
            (Some(Namespace), "pg_namespace", 2615, 11, 10047, "r"),
            (Some(Opclasses), "pg_opclass", 2616, 11, 10013, "r"),
            (Some(Operators), "pg_operator", 2617, 11, 10009, "r"),
            (None, "pg_class_oid_index", 2662, 11, 0, "i"),
            (Some(Extensions), "pg_extension", 3079, 11, 10074, "r"),
            (
                Some(Partitioned),
                "pg_partitioned_table",
                3350,
                11,
                10099,
                "r",
            ),
            (Some(Collations), "pg_collation", 3456, 11, 10095, "r"),
            (Some(Enums), "pg_enum", 3501, 11, 10045, "r"),
            (Some(Ranges), "pg_range", 3541, 11, 10101, "r"),
            (Some(Publication), "pg_publication", 6104, 11, 10107, "r"),
            (Some(Roles), "pg_roles", 12000, 11, 12002, "v"),
            (Some(Sequences), "pg_sequences", 12048, 11, 12050, "v"),
            (None, "pg_locks", 12073, 11, 12075, "v"),
            (None, "pg_stat_activity", 12226, 11, 12228, "v"),
            (Some(Slots), "pg_replication_slots", 12261, 11, 12263, "v"),
            (Some(Columns), "columns", 13787, 13699, 13789, "v"),
            (Some(KeyUsage), "key_column_usage", 13820, 13699, 13822, "v"),
            (
                Some(TableConstraints),
                "table_constraints",
                13902,
                13699,
                13904,
                "v",
            ),
            (Some(Tables), "tables", 13916, 13699, 13918, "v"),
        ]
        .into_iter()
    }

    fn attributes() -> &'static Attributes {
        static FIELDS: OnceLock<Attributes> = OnceLock::new();
        FIELDS.get_or_init(|| {
            include_str!("builtin/attributes.tsv")
                .lines()
                .map(|line| {
                    let mut parts = line.split('\t');
                    let id = parts.next().unwrap().parse::<i64>().unwrap();
                    let name = parts.next().unwrap();
                    let number = parts.next().unwrap().parse::<i64>().unwrap();
                    let required = parts.next() == Some("t");
                    let mut next = || parts.next().unwrap().parse::<i64>().unwrap();
                    (
                        (id, name),
                        AttributeLayout {
                            number,
                            required,
                            ty: next(),
                            collation: next(),
                            dimensions: next(),
                            length: next(),
                            modifier: next(),
                        },
                    )
                })
                .collect()
        })
    }

    pub(crate) fn inventory(self) -> &'static [Row] {
        macro_rules! table {
            ($file:literal) => {{
                static ROWS: OnceLock<Vec<Row>> = OnceLock::new();
                ROWS.get_or_init(|| self.read_inventory(include_str!($file)))
            }};
        }
        match self {
            Self::Methods => {
                static ROWS: OnceLock<Vec<Row>> = OnceLock::new();
                ROWS.get_or_init(|| {
                    vec![
                        vec![
                            Integer(2),
                            Text("heap".into()),
                            Registered(3, "heap_tableam_handler".into()),
                            Text("t".into()),
                        ],
                        vec![
                            Integer(403),
                            Text("btree".into()),
                            Registered(330, "bthandler".into()),
                            Text("i".into()),
                        ],
                    ]
                })
            }
            Self::Opclasses => {
                static ROWS: OnceLock<Vec<Row>> = OnceLock::new();
                ROWS.get_or_init(|| {
                    [
                        (1978, Type::Int4),
                        (1979, Type::Int2),
                        (1981, Type::Oid),
                        (3124, Type::Int8),
                        (3126, Type::Text),
                    ]
                    .into_iter()
                    .map(|(id, ty)| {
                        vec![
                            Integer(id),
                            Integer(403),
                            Text(format!("{}_ops", ty.name())),
                            Integer(11),
                            Integer(10),
                            Integer(match ty {
                                Type::Oid => 1989,
                                Type::Text => 1994,
                                _ => 1976,
                            }),
                            Integer(ty as i64),
                            Bool(true),
                            Integer(0),
                        ]
                    })
                    .collect()
                })
            }
            Self::Indexes => {
                static ROWS: OnceLock<Vec<Row>> = OnceLock::new();
                ROWS.get_or_init(|| vec![Metadata::index_row(2662, 1259, 1, 1981, true)])
            }
            Self::Class => {
                static ROWS: OnceLock<Vec<Row>> = OnceLock::new();
                ROWS.get_or_init(|| {
                    Self::relations()
                        .map(|(_, name, id, ns, ty, kind)| {
                            // relnatts counts the full PG layout even when only
                            // a subset of columns can be projected by VEDB.
                            let natts = Self::attributes()
                                .keys()
                                .filter(|(oid, _)| *oid == id)
                                .count();
                            vec![
                                Integer(id),
                                Text(name.into()),
                                Integer(ns),
                                Text(kind.into()),
                                Integer(ty),
                                Text("n".into()),
                                Integer(10),
                                Text("p".into()),
                                Integer(natts as i64),
                                Bool(false),
                                Integer(match kind {
                                    "r" => 2,
                                    "i" => 403,
                                    _ => 0,
                                }),
                                Null,
                                Integer(0),
                                Integer(-1),
                            ]
                        })
                        .collect()
                })
            }
            Self::Attribute => {
                static ROWS: OnceLock<Vec<Row>> = OnceLock::new();
                ROWS.get_or_init(|| {
                    let attributes = Self::attributes();
                    Self::relations()
                        .flat_map(|(src, _, id, ..)| {
                            attributes.iter().filter_map(move |(&(relation, name), a)| {
                                if relation != id
                                    || src.is_some_and(|source| {
                                        !source.fields().iter().any(|&(column, _)| column == name)
                                    })
                                {
                                    return None;
                                }
                                Some(vec![
                                    Integer(id),
                                    Text(name.into()),
                                    Integer(a.ty),
                                    Integer(a.number),
                                    Integer(a.modifier),
                                    Bool(a.required),
                                    Bool(false),
                                    Text(String::new()),
                                    Text(String::new()),
                                    Bool(false),
                                    Integer(a.collation),
                                    Integer(a.length),
                                    Integer(a.dimensions),
                                ])
                            })
                        })
                        .collect()
                })
            }
            Self::Types => table!("builtin/types.tsv"),
            Self::Routines => table!("builtin/routines.tsv"),
            Self::Operators => table!("builtin/operators.tsv"),
            Self::Casts => table!("builtin/casts.tsv"),
            Self::Collations => {
                static ROWS: OnceLock<Vec<Row>> = OnceLock::new();
                ROWS.get_or_init(|| {
                    let mut rows = self.read_inventory(include_str!("builtin/collations.tsv"));
                    let mut ascii = rows[1].clone();
                    ascii[0] = Integer(16382);
                    ascii[1] = Text("vedb_ascii".into());
                    rows.push(ascii);
                    rows
                })
            }
            _ => &[],
        }
    }

    fn read_inventory(self, data: &str) -> Vec<Row> {
        data.lines()
            .map(|line| {
                let mut cells = line.split('\t');
                let mut row: Row = self
                    .fields()
                    .iter()
                    .map(|(_, ty)| {
                        let value = cells.next().expect("inventory row");
                        if value == r"\N" {
                            return Null;
                        }
                        match ty {
                            Type::Bool => Bool(value == "t"),
                            Type::Oid | Type::Int2 | Type::Int4 | Type::Float4 => {
                                Integer(value.parse().expect("inventory number"))
                            }
                            Type::Regproc => {
                                let (oid, name) = value.split_once(':').expect("regproc");
                                Registered(oid.parse().expect("routine OID"), name.into())
                            }
                            _ => Text(value.into()),
                        }
                    })
                    .collect();
                // The direct driver projection reads the display name after the last column.
                if self == Self::Types {
                    row.push(Text(cells.next().expect("type spelling").into()));
                }
                if self == Self::Routines {
                    // Name resolution sees overloads outside the admitted subset.
                    row.push(Text(cells.next().expect("routine spelling").into()));
                    row.push(Bool(cells.next().expect("routine ambiguity") == "t"));
                }
                assert!(cells.next().is_none());
                row
            })
            .collect()
    }
}

impl Metadata {
    // Typmods constrain stored values but never change the resolved type OID.
    // Validate them before discarding them, including the suffix of timestamp(p).
    pub(super) fn type_spelling(name: &str) -> Result<String, Diagnostic> {
        let syntax = || error("42601", "invalid type modifier");
        let bad = || error("22023", "type modifier out of range");
        let Some((base, tail)) = name.split_once('(') else {
            if name.contains(')') {
                return Err(syntax());
            }
            return Ok(name.to_owned());
        };
        let (modifier, suffix) = tail.split_once(')').ok_or_else(syntax)?;
        let base = base.trim_end();
        let kind = base.strip_prefix("pg_catalog.").unwrap_or(base);
        let suffix = suffix.trim();
        let zone = suffix.strip_suffix("[]").unwrap_or(suffix).trim_end();
        if !zone.is_empty()
            && !(kind == "timestamp" && matches!(zone, "with time zone" | "without time zone"))
        {
            return Err(syntax());
        }
        let modifier = modifier.trim();
        if modifier.is_empty() {
            return Err(syntax());
        }
        match kind {
            "varchar" | "character varying" | "timestamp" | "timestamptz" => {
                let length = modifier.parse::<i32>().map_err(|_| syntax())?;
                if length < 0 {
                    return Err(syntax());
                }
                if matches!(kind, "varchar" | "character varying")
                    && !(1..=10485760).contains(&length)
                {
                    return Err(bad());
                }
            }
            "decimal" | "numeric" => {
                let mut values = modifier.split(',').map(|v| {
                    v.trim()
                        .parse::<i32>()
                        .map_err(|_| error("22P02", "invalid numeric modifier"))
                });
                let precision = values.next().unwrap()?;
                let scale = values.next().transpose()?.unwrap_or(0);
                if values.next().is_some()
                    || !(1..=1000).contains(&precision)
                    || !(-1000..=1000).contains(&scale)
                {
                    return Err(bad());
                }
            }
            _ => return Err(syntax()),
        }
        Ok(if zone.is_empty() {
            format!("{base}{suffix}")
        } else {
            format!("{base} {suffix}")
        })
    }

    pub(crate) fn builtin_type(name: &str) -> Option<&'static Row> {
        let name = name.trim().to_ascii_lowercase();
        let schema = name.strip_prefix("pg_catalog.");
        let bare = schema.unwrap_or(&name);
        // Unqualified SQL CHAR means bpchar, outside the inventory. The
        // internal one-byte type is spelled "char" or pg_catalog.char.
        if schema.is_none() && matches!(bare, "char" | "char[]") {
            return None;
        }
        let bare = match bare {
            "\"char\"" => "char",
            "\"char\"[]" => "_char",
            _ => bare,
        };
        let canonical = match bare {
            "int" => "int4",
            "int[]" => "_int4",
            "decimal" => "numeric",
            "decimal[]" => "_numeric",
            _ => bare,
        };
        Source::Types.inventory().iter().find(|r| {
            let Text(n) = &r[1] else { unreachable!() };
            let Text(display) = r.last().unwrap() else {
                unreachable!()
            };
            if r[5] == Integer(13699) {
                return display == &name;
            }
            n == bare
                || (schema.is_none() && (n == canonical || display == canonical))
                || bare
                    .strip_suffix("[]")
                    .is_some_and(|elem| n.strip_prefix('_') == Some(elem))
        })
    }

    pub(crate) fn inventory_only(&self) -> bool {
        matches!(
            self.source,
            Source::Methods
                | Source::Opclasses
                | Source::Routines
                | Source::Operators
                | Source::Casts
                | Source::Collations
                | Source::Extensions
                | Source::Enums
                | Source::Ranges
        )
    }

    pub(crate) fn composite(
        oid: i64,
        namespace: i64,
        owner: i64,
        table: &str,
        display: &str,
    ) -> [Row; 2] {
        let template = |id| {
            Source::Types
                .inventory()
                .iter()
                .find(|r| r[0] == Integer(id))
                .unwrap()
                .clone()
        };
        let mut ty = template(2249); // PostgreSQL record I/O routines
        ty[0] = Integer(oid + 2);
        ty[1] = Text(table.into());
        ty[2] = Integer(oid + 1);
        ty[4] = Integer(oid);
        ty[5] = Integer(namespace);
        ty[6] = Integer(owner);
        ty[9] = Text("c".into());
        ty[10] = Text("C".into());
        *ty.last_mut().unwrap() = Text(display.into());
        let mut array = template(1007);
        array[0] = Integer(oid + 1);
        array[1] = Text(format!("_{table}"));
        array[5] = Integer(namespace);
        array[6] = Integer(owner);
        array[13] = Integer(oid + 2);
        array[20] = Text("d".into());
        *array.last_mut().unwrap() = Text(format!("{display}[]"));
        [ty, array]
    }
}
