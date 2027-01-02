//! Session parameters used by PostgreSQL's logical migration tools.
//! Accept only modes compatible with the execution engine. Both positive
//! float precisions select shortest output. Scans are independent, and
//! policy DDL and function definitions are unsupported, so changing those
//! preferences cannot disable a permission check or admit an unchecked body.

// Canonical name, default and optional second supported value.
struct Spec(&'static str, &'static str, Option<&'static str>);

const SPECS: &[Spec] = &[
    Spec("statement_timeout", "0", None),
    Spec("idle_in_transaction_session_timeout", "0", None),
    Spec("transaction_timeout", "0", None),
    Spec("client_encoding", "UTF8", None),
    Spec("standard_conforming_strings", "on", None),
    Spec("DateStyle", "ISO, MDY", None),
    Spec("IntervalStyle", "postgres", None),
    Spec("xmloption", "content", None),
    Spec("default_tablespace", "", None),
    Spec("default_table_access_method", "heap", None),
    Spec("check_function_bodies", "on", Some("off")),
    Spec("row_security", "on", Some("off")),
    Spec("synchronize_seqscans", "on", Some("off")),
    Spec("client_min_messages", "notice", Some("warning")),
    Spec("extra_float_digits", "1", Some("3")),
];

#[derive(Default, Clone, Copy)]
pub(crate) struct Values([bool; SPECS.len()]);

#[derive(Clone, Copy)]
pub(crate) struct Key(usize);

pub(crate) struct Change {
    key: Key,
    alternate: bool,
    pub(crate) reset: bool,
}

impl Key {
    pub(super) fn find(name: &str) -> Option<Self> {
        let name = name
            .strip_prefix('"')
            .and_then(|v| v.strip_suffix('"'))
            .unwrap_or(name);
        SPECS
            .iter()
            .position(|Spec(key, _, _)| key.eq_ignore_ascii_case(name))
            .map(Self)
    }

    pub(super) fn reset(self) -> Change {
        Change {
            key: self,
            alternate: false,
            reset: true,
        }
    }

    pub(super) fn change(self, raw: &str, original: &str) -> Option<Change> {
        let Spec(_, default, alternate) = SPECS[self.0];
        // Preserve the spelling of quoted names such as the table access
        // method. Unquoted identifiers use the scanner's folded form.
        let literal = super::scan::is_text(raw).then(|| super::scan::text(original));
        let text = literal.as_deref().unwrap_or(raw);
        let canonical = match (default, text) {
            ("heap", name) if name != "heap" && raw != "default" => return None,
            ("ISO, MDY", v) if v.eq_ignore_ascii_case("iso") => "ISO, MDY",
            ("on", v) if v.eq_ignore_ascii_case("false") => "off",
            ("on", v) if v.eq_ignore_ascii_case("true") => "on",
            _ => text,
        };
        let alternate = if raw == "default" || default.eq_ignore_ascii_case(canonical) {
            false
        } else if alternate.is_some_and(|v| v.eq_ignore_ascii_case(canonical)) {
            true
        } else {
            return None;
        };
        Some(Change {
            key: self,
            alternate,
            reset: false,
        })
    }

    pub(crate) fn show(self, values: Values) -> (&'static str, &'static str) {
        let Spec(name, default, alternate) = SPECS[self.0];
        let value = if values.0[self.0] {
            alternate.expect("validated non-default setting")
        } else {
            default
        };
        (name, value)
    }
}

impl Change {
    pub(crate) fn apply(self, values: &mut Values) {
        values.0[self.key.0] = self.alternate;
    }
}
