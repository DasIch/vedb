//! Partitions own key intervals within one shared parent heap.
//! All versions of a row share a home. A key change therefore switches
//! intervals at exactly the same outcome as the replacement tuple.
use super::*;
use std::ops::RangeInclusive;

type Interval = RangeInclusive<i64>;
// Bound retained portal plans and per-page index probes.
const MAX_PARTITIONS: usize = 32;

pub(super) fn descriptor(text: &str) -> bool {
    text.starts_with("!R") || text.starts_with("!B")
}

fn error(code: &'static str, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        message,
        position: 0,
    }
}

fn child(text: &str) -> Option<(usize, Interval, &str)> {
    let (meta, base) = text.strip_prefix("!B")?.split_once(';')?;
    let (root, bounds) = meta.split_once(',')?;
    let (low, high) = bounds.split_once(',')?;
    let low = low.parse::<i64>().ok()?;
    let high = high.parse::<i64>().ok()?;
    (low < high).then_some((root.parse().ok()?, low..=high.checked_sub(1)?, base))
}

pub(super) fn parent_root(text: &str) -> Option<usize> {
    child(text).map(|(root, _, _)| root)
}

pub(super) fn fields(text: &str) -> Result<Vec<sql::Field>, InvalidRedo> {
    let invalid = "invalid partition descriptor";
    let base = text
        .strip_prefix("!R")
        .or_else(|| child(text).map(|(_, _, b)| b))
        .ok_or(invalid)?;
    let plain = unique::split(base).map_or(base, |(_, b)| b);
    if plain.starts_with("!L")
        || descriptor(plain)
        || plain.starts_with("!@")
        || plain.starts_with("!A")
        || plain.starts_with("!C")
    {
        return Err(invalid);
    }
    let columns = tuple::fields(base)?;
    secondary::column(&columns).ok_or(invalid)?;
    Ok(columns)
}

fn overlap(a: &Interval, b: &Interval) -> bool {
    a.start() <= b.end() && b.start() <= a.end()
}

impl Heap {
    fn intervals(&self, parent: Relation, writer: Option<u64>) -> impl Iterator<Item = Interval> {
        self.visible_bindings(parent.0, writer)
            .filter_map(move |binding| {
                let (root, bounds, _) = child(&binding.descriptor)?;
                (root == parent.1).then_some(bounds)
            })
    }

    fn check_interval(
        &self,
        parent: Relation,
        writer: Option<u64>,
        base: &str,
        low: i64,
        high: i64,
    ) -> Result<(), Diagnostic> {
        let fields = tuple::fields(base).map_err(storage_error)?;
        let ty = fields
            [secondary::column(&fields).ok_or_else(|| error("42P17", "missing partition key"))?]
        .ty;
        if !alter::fits(ty, low) || !alter::fits(ty, high) {
            return Err(error("22003", "partition bound out of range"));
        }
        if low >= high {
            return Err(error("42P17", "empty partition range"));
        }
        // Embedded sessions bypass listener locks. Serialize child allocation
        // per parent through the owning writer's outcome, including capacity.
        if self
            .pending_bindings(parent.0, writer)
            .any(|b| child(&b.descriptor).is_some_and(|(root, _, _)| root == parent.1))
        {
            return Err(error("55P03", "partition definition in progress"));
        }
        for (i, bounds) in self.intervals(parent, writer).enumerate() {
            if overlap(&bounds, &(low..=high - 1)) {
                return Err(error("42P17", "overlapping partition"));
            }
            if i + 1 >= MAX_PARTITIONS {
                return Err(error("54000", "too many partitions"));
            }
        }
        Ok(())
    }

    pub(super) fn validate_partition(
        &self,
        db: DatabaseId,
        writer: Option<u64>,
        text: &str,
    ) -> Result<(), InvalidRedo> {
        let (root, range, base) = child(text).ok_or("invalid partition bounds")?;
        let relation = Relation(db, root);
        if !self
            .visible_bindings(db, writer)
            .any(|b| b.relation == relation && b.descriptor.strip_prefix("!R") == Some(base))
        {
            return Err("invalid partition parent");
        }
        self.check_interval(relation, writer, base, *range.start(), range.end() + 1)
            .map_err(|_| "invalid partition interval")
    }

    pub(super) fn partition_layout(
        &self,
        session: &Session,
        table: &str,
        low: i64,
        high: i64,
    ) -> Result<String, Diagnostic> {
        let (_, parent) = self
            .resolve_relation(session, table)
            .ok_or_else(|| error("42P01", "unknown parent"))?;
        parent.check_owner(session)?;
        let base = parent
            .descriptor
            .strip_prefix("!R")
            .ok_or_else(|| error("42P17", "parent is not partitioned"))?;
        self.check_interval(
            parent.relation,
            session.transaction.state.writer(),
            base,
            low,
            high,
        )?;
        Ok(format!("!B{},{low},{high};{base}", parent.relation.1))
    }

    pub(super) fn partition_binding(
        &self,
        session: &Session,
        binding: &Binding,
    ) -> Result<(Binding, Option<Interval>), Diagnostic> {
        if let Some((root, range, _)) = child(&binding.descriptor) {
            let relation = Relation(session.database, root);
            let parent = self
                .visible_bindings(session.database, session.transaction.state.writer())
                .find(|b| b.relation == relation)
                .ok_or_else(|| error("XX001", "missing partition parent"))?;
            return Ok((parent.clone(), Some(range)));
        }
        Ok((binding.clone(), None))
    }

    pub(super) fn prune(
        &self,
        session: &Session,
        binding: &Binding,
        bound: Option<Interval>,
        fields: &[sql::Field],
        plan: &mut sql::typed::Plan,
    ) {
        if !binding.descriptor.starts_with("!R") {
            return;
        }
        let column = secondary::column(fields).unwrap();
        let predicate = plan.integer_range(column);
        let mut ranges = bound.map_or_else(
            || {
                self.intervals(binding.relation, session.transaction.state.writer())
                    .collect::<Vec<_>>()
            },
            |r| vec![r],
        );
        ranges.retain(|range| predicate.as_ref().is_none_or(|p| overlap(range, p)));
        plan.partitions = Some((column, ranges));
    }

    pub(super) fn route(
        &self,
        session: &Session,
        binding: &Binding,
        fields: &[sql::Field],
        row: &sql::Row,
    ) -> Result<(), Diagnostic> {
        if !binding.descriptor.starts_with("!R") {
            return Ok(());
        }
        if let Some(key) = secondary::key(&row[secondary::column(fields).unwrap()])
            && self
                .intervals(binding.relation, session.transaction.state.writer())
                .any(|range| range.contains(&key))
        {
            return Ok(());
        }
        Err(error("23514", "no partition found for row"))
    }
}
