//! ISO civil timestamps and instants. Only UTC microseconds cross the
//! persistence boundary for timestamptz. Session rules apply at execution.
use super::{Diagnostic, Scalar, Type, types::error};
use chrono::{DateTime, Datelike, FixedOffset, NaiveDateTime, Offset, TimeZone, Utc};
use chrono_tz::{GapInfo, Tz};

const EPOCH: i64 = 946_684_800_000_000;

fn invalid() -> Diagnostic {
    error("22007", "invalid input syntax for timestamp")
}
fn range() -> Diagnostic {
    error("22008", "timestamp field out of range")
}

pub(super) fn zone(s: &str) -> Option<Tz> {
    Tz::from_str_insensitive(s).ok()
}

pub(super) fn display_instant(t: &DateTime<Tz>) -> String {
    // Historical local mean times may have a seconds component.
    let offset = t.format("%::z").to_string();
    format!(
        "{}{}",
        display(t.naive_local()),
        offset.trim_end_matches(":00")
    )
}

pub(super) fn instant(local: NaiveDateTime, zone: Tz) -> Result<DateTime<Tz>, Diagnostic> {
    // PG uses the post-transition offset for a fold and the pre-transition
    // offset for a gap. In either case it selects the later UTC instant.
    if let Some(time) = zone.from_local_datetime(&local).latest() {
        return Ok(time);
    }
    let (.., offset) = GapInfo::new(&local, &zone)
        .and_then(|gap| gap.begin)
        .ok_or_else(range)?;
    Ok(offset
        .fix()
        .from_local_datetime(&local)
        .single()
        .ok_or_else(range)?
        .with_timezone(&zone))
}

fn offset(s: &str) -> Result<FixedOffset, Diagnostic> {
    let bad = || error("22009", "time zone displacement out of range");
    let sign = if s.starts_with('-') { -1 } else { 1 };
    let digits = &s[1..];
    let (h, m) = if let Some(pair) = digits.split_once(':') {
        pair
    } else if digits.len() == 4 && digits.is_ascii() {
        digits.split_at(2)
    } else {
        (digits, "00")
    };
    let number = |v: &str| {
        if v.len() > 2 || !v.bytes().all(|b| b.is_ascii_digit()) {
            return Err(invalid());
        }
        v.parse::<i32>().map_err(|_| invalid())
    };
    let (m, sec) = m.split_once(':').unwrap_or((m, "00"));
    let (h, m, sec) = (number(h)?, number(m)?, number(sec)?);
    if h > 15 || m > 59 || sec > 59 {
        return Err(bad());
    }
    FixedOffset::east_opt(sign * (h * 3600 + m * 60 + sec)).ok_or_else(bad)
}

pub(super) fn parse(s: &str, ty: Type, session: Tz) -> Result<Scalar, Diagnostic> {
    let s = s.trim_ascii();
    let (date, rest) = s.split_once([' ', 'T']).unwrap_or((s, "00:00"));
    let date =
        chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").map_err(|err| match err.kind() {
            chrono::format::ParseErrorKind::Impossible
            | chrono::format::ParseErrorKind::OutOfRange => range(),
            _ => invalid(),
        })?;
    if !(1..=9999).contains(&date.year()) {
        return Err(range());
    }
    let rest = rest.trim_ascii();
    let (clock, suffix) = rest.split_at(rest.find(['+', '-', ' ', 'Z', 'z']).unwrap_or(rest.len()));
    let (clock, fraction) = clock.split_once('.').unwrap_or((clock, "0"));
    let mut parts = clock.split(':');
    let number = |v: &str| v.parse::<u32>().map_err(|_| invalid());
    let h = number(parts.next().unwrap())?;
    let m = number(parts.next().ok_or_else(invalid)?)?;
    let sec = number(parts.next().unwrap_or("0"))?;
    if parts.next().is_some() || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    if fraction.len() > 6 {
        return Err(error("0A000", "sub-microsecond precision unsupported"));
    }
    let micros = number(fraction)? * 10u32.pow(6 - fraction.len() as u32);
    let local = date
        .and_hms_micro_opt(h, m, sec, micros)
        .ok_or_else(range)?;
    let value = match suffix.trim_ascii().to_ascii_lowercase().as_str() {
        "" => instant(local, session)?,
        "z" | "utc" => local.and_utc().with_timezone(&session),
        s if s.starts_with(['+', '-']) => offset(s)?
            .from_local_datetime(&local)
            .single()
            .ok_or_else(range)?
            .with_timezone(&session),
        s => instant(local, zone(s).ok_or_else(invalid)?)?.with_timezone(&session),
    };
    Ok(if ty == Type::Timestamp {
        Scalar::Timestamp(local)
    } else {
        Scalar::Timestamptz(value)
    })
}

pub(super) fn display(local: NaiveDateTime) -> String {
    let mut s = local.to_string();
    if s.contains('.') {
        s.truncate(s.trim_end_matches('0').len());
    }
    s
}

pub(super) fn binary(local: NaiveDateTime) -> Vec<u8> {
    (local.and_utc().timestamp_micros() - EPOCH)
        .to_be_bytes()
        .to_vec()
}

impl Scalar {
    pub(crate) fn decode_timestamp(ty: Type, data: &[u8]) -> Option<Self> {
        let micros = i64::from_be_bytes(data.try_into().ok()?).checked_add(EPOCH)?;
        let dt = DateTime::<Utc>::from_timestamp_micros(micros)?;
        if !(0..=10000).contains(&dt.year()) {
            return None;
        }
        Some(if ty == Type::Timestamp {
            Self::Timestamp(dt.naive_utc())
        } else {
            Self::Timestamptz(dt.with_timezone(&Tz::UTC))
        })
    }
}

#[test]
fn all_iana_names_resolve_and_round_trip() {
    for tz in chrono_tz::TZ_VARIANTS {
        assert_eq!(zone(&tz.name().to_ascii_lowercase()), Some(tz));
        for timestamp in ["1900-01-01 00:00Z", "2020-06-02 12:34:56.123456Z"] {
            let Scalar::Timestamptz(value) = parse(timestamp, Type::Timestamptz, tz).unwrap()
            else {
                unreachable!()
            };
            let text = display_instant(&value);
            assert_eq!(
                parse(&text, Type::Timestamptz, Tz::UTC).unwrap(),
                Scalar::Timestamptz(value),
                "{tz}: {text}"
            );
        }
    }
}
