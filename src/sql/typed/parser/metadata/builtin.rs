//! PostgreSQL 18 bootstrap identities for the supported catalog surface.
//! inventory.sql generates these immutable tables, independent of user storage.
use super::*;
use Scalar::{Bool, Integer, Null, Registered, Text};
use std::sync::OnceLock;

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

    pub(crate) fn inventory(self) -> &'static [Row] {
        macro_rules! table {
            ($file:literal) => {{
                static ROWS: OnceLock<Vec<Row>> = OnceLock::new();
                ROWS.get_or_init(|| self.read_inventory(include_str!($file)))
            }};
        }
        match self {
            Self::Types => table!("builtin/types.tsv"),
            Self::Routines => table!("builtin/routines.tsv"),
            Self::Operators => table!("builtin/operators.tsv"),
            Self::Casts => table!("builtin/casts.tsv"),
            Self::Collations => table!("builtin/collations.tsv"),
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
            "timestamp with time zone" => "timestamptz",
            _ => bare,
        };
        Source::Types.inventory().iter().find(|r| {
            let Text(n) = &r[1] else { unreachable!() };
            let Text(display) = r.last().unwrap() else {
                unreachable!()
            };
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
            Source::Routines
                | Source::Operators
                | Source::Casts
                | Source::Collations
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
