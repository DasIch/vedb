//! Session parameters used by PostgreSQL's logical migration tools.
//! Accept only modes compatible with the execution engine. Both positive
//! float precisions select shortest output. Scans are independent, and
//! policy DDL and function definitions are unsupported, so changing those
//! preferences cannot disable a permission check or admit an unchecked body.

struct Spec {
    name: &'static str,
    default: &'static str,
    alternate: Option<&'static str>,
}

const fn fixed(name: &'static str, default: &'static str) -> Spec {
    Spec {
        name,
        default,
        alternate: None,
    }
}

const fn choice(name: &'static str, default: &'static str, alternate: &'static str) -> Spec {
    Spec {
        name,
        default,
        alternate: Some(alternate),
    }
}

const SPECS: &[Spec] = &[
    fixed("statement_timeout", "0"),
    fixed("idle_in_transaction_session_timeout", "0"),
    fixed("transaction_timeout", "0"),
    fixed("client_encoding", "UTF8"),
    fixed("standard_conforming_strings", "on"),
    fixed("DateStyle", "ISO, MDY"),
    fixed("IntervalStyle", "postgres"),
    fixed("xmloption", "content"),
    fixed("default_tablespace", ""),
    fixed("default_table_access_method", "heap"),
    choice("check_function_bodies", "on", "off"),
    choice("row_security", "on", "off"),
    choice("synchronize_seqscans", "on", "off"),
    choice("client_min_messages", "notice", "warning"),
    choice("extra_float_digits", "1", "3"),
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
            .position(|spec| spec.name.eq_ignore_ascii_case(name))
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
        let spec = &SPECS[self.0];
        // Preserve the spelling of quoted names such as the table access
        // method. Unquoted identifiers use the scanner's folded form.
        let literal = super::scan::is_text(raw).then(|| super::scan::text(original));
        let text = literal.as_deref().unwrap_or(raw);
        let canonical = match (spec.default, text) {
            ("heap", name) if name != "heap" && raw != "default" => return None,
            ("ISO, MDY", v) if v.eq_ignore_ascii_case("iso") => "ISO, MDY",
            ("on", v) if v.eq_ignore_ascii_case("false") => "off",
            ("on", v) if v.eq_ignore_ascii_case("true") => "on",
            _ => text,
        };
        let alternate = if raw == "default" || spec.default.eq_ignore_ascii_case(canonical) {
            false
        } else if spec
            .alternate
            .is_some_and(|v| v.eq_ignore_ascii_case(canonical))
        {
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
        let spec = &SPECS[self.0];
        let value = if values.0[self.0] {
            spec.alternate.expect("validated non-default setting")
        } else {
            spec.default
        };
        (spec.name, value)
    }
}

impl Change {
    pub(crate) fn apply(self, values: &mut Values) {
        values.0[self.key.0] = self.alternate;
    }
}
