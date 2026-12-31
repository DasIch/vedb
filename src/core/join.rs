//! Connected inner equijoins. Binding fixes FROM order and validates equality.
//! Physical scan order is independent of projection layout.
use super::*;
mod search;

pub(super) struct Source {
    pub relation: Relation,
    pub fields: Vec<sql::Field>,
    pub visibility: RewriteVisibility,
    pub defaults: Option<Vec<i64>>,
    pub pages: usize,
    pub last_count: usize,
    pub name: String,
}

struct Stats {
    pages: u64,
    rows: u64,
}

impl Source {
    fn stats(&self) -> Stats {
        // Last page occupancy is known at Bind. Use a fixed density prior
        // for older pages until we have sampled, visibility-aware statistics.
        let pages = self.pages as u64;
        Stats {
            pages,
            rows: (pages - 1)
                .saturating_mul(128)
                .saturating_add(self.last_count as u64),
        }
    }
}

struct Physical {
    sort_outer: bool,
    expansions: usize,
    order: Vec<usize>,
    estimates: Vec<u64>,
}

// Keep strategy selection out of the SQL interface and executor.
fn search_budget(strategy: Option<&str>, n: usize, ordered: bool) -> usize {
    match strategy {
        Some("greedy") => n * n,
        Some("beam") => n + 2 * n * (n - 1),
        Some("exact") => {
            let extra = if ordered { (1 << (n - 1)) - 2 } else { 0 };
            n * ((1 << n) - 1 + extra)
        }
        _ => 512,
    }
}

#[test]
fn benchmark_budgets_cover_every_supported_join_size() {
    // Root plus one or two prefixes per intermediate depth. Exact
    // search reserves every proper subset in the dense graph.
    // Ordered search can keep two alternatives per proper subset
    // containing the required input, except for its singleton.
    for (n, greedy, beam, exact, ordered) in [
        (2, 4, 6, 6, 6),
        (3, 9, 15, 21, 27),
        (4, 16, 28, 60, 84),
        (5, 25, 45, 155, 225),
        (6, 36, 66, 378, 558),
        (7, 49, 91, 889, 1323),
        (8, 64, 120, 2040, 3048),
    ] {
        assert_eq!(search_budget(Some("greedy"), n, false), greedy);
        assert_eq!(search_budget(Some("beam"), n, false), beam);
        assert_eq!(search_budget(Some("exact"), n, false), exact);
        assert_eq!(search_budget(Some("exact"), n, true), ordered);
        assert_eq!(search_budget(None, n, false), 512);
    }
}

struct OuterOrder {
    source: usize,
    offset: usize,
    width: u64,
    joined_width: u64,
}

fn search(inputs: &[Stats], keys: &[sql::typed::Edge], outer: Option<&OuterOrder>) -> Physical {
    let n = inputs.len();
    let mut adjacent = vec![0; n];
    for (i, key) in keys.iter().enumerate() {
        adjacent[key.parent] |= 1 << (i + 1);
        adjacent[i + 1] |= 1 << key.parent;
    }
    // Estimate each subset in logical order, applying one percent
    // selectivity for every equality internal to the subset.
    let mut rows = vec![1u64; 1 << n];
    for mask in 1usize..rows.len() {
        let i = mask.ilog2() as usize;
        let rest = mask ^ (1 << i);
        let product = rows[rest].saturating_mul(inputs[i].rows);
        rows[mask] = if adjacent[i] & rest as u64 != 0 {
            product.div_ceil(100)
        } else {
            product
        };
    }
    // Price one unit per scalar moved into a sort. Subtract the cost
    // common to both placements. Never pay extra to sort the outer.
    let saving = outer.map_or(0, |o| {
        let final_cost = rows[rows.len() - 1].saturating_mul(o.joined_width);
        final_cost.saturating_sub(inputs[o.source].rows.saturating_mul(o.width))
    });
    let graph = search::Graph {
        adjacent,
        rows,
        scan_cost: inputs
            .iter()
            .map(|s| s.pages.saturating_mul(100).saturating_add(s.rows))
            .collect(),
        ordered: outer.map(|o| o.source),
        sort_cost: saving,
    };
    #[cfg(feature = "join-bench")]
    let strategy = option_env!("VEDB_JOIN_BENCH");
    #[cfg(not(feature = "join-bench"))]
    let strategy = None;
    let ordered = graph.useful_order();
    let (plan, expansions) = graph.plan(search_budget(strategy, n, ordered.is_some()));
    let order = plan.expect("connected join of at most eight inputs").order;
    let mut estimates = vec![0; n + 1];
    let mut mask = 0;
    for &i in &order {
        estimates[i] = graph.rows[mask].saturating_mul(inputs[i].rows);
        mask |= 1 << i;
    }
    estimates[n] = graph.rows[mask];
    Physical {
        sort_outer: ordered == Some(order[0]),
        order,
        expansions,
        estimates,
    }
}

pub(super) struct Logical {
    pub sources: Vec<Source>,
    pub keys: Vec<sql::typed::Edge>,
    pub plan: sql::typed::Plan,
    pub analyze: bool,
}

impl Logical {
    // A nested loop preserves all keys of its outer input. Only push
    // through infallible equality and never through filters or grouping.
    fn outer_order(&self) -> Option<OuterOrder> {
        if !self.plan.can_order_input()
            || self.keys.iter().enumerate().any(|(i, edge)| {
                self.sources[edge.parent].fields[edge.left].ty
                    != self.sources[i + 1].fields[edge.right].ty
            })
        {
            return None;
        }
        let joined_width = self.sources.iter().map(|s| s.fields.len() as u64).sum();
        let mut offset = 0;
        for (source, input) in self.sources.iter().enumerate() {
            let width = input.fields.len();
            if self
                .plan
                .order
                .iter()
                .all(|key| (offset..offset + width).contains(&key.slot))
            {
                // A frozen one-page input bounds even unmatched rows.
                // Keep the entire sort in the existing in-memory allowance.
                return (input.pages == 1
                    && input.fields.iter().all(|f| f.ty == sql::Type::Int4)
                    && sql::typed::Ordered::fits_fixed(input.last_count, width))
                .then_some(OuterOrder {
                    source,
                    offset,
                    width: width as u64,
                    joined_width,
                });
            }
            offset += width;
        }
        None
    }

    pub(super) fn open(
        self,
        core: &Core,
        writer: Option<u64>,
        snapshot: Option<Arc<Snapshot>>,
        pin: Arc<u64>,
    ) -> Join {
        let n = self.sources.len();
        let outer = self.outer_order();
        let physical = search(
            &self.sources.iter().map(Source::stats).collect::<Vec<_>>(),
            &self.keys,
            outer.as_ref(),
        );
        let outer_sort = outer.filter(|_| physical.sort_outer).map(|o| {
            let keys: Vec<_> = self
                .plan
                .order
                .iter()
                .map(|k| sql::typed::SortKey {
                    slot: k.slot - o.offset,
                    ..*k
                })
                .collect();
            // LIMIT counts joined rows, including duplicate matches.
            (sql::typed::Ordered::new(&keys, &[], usize::MAX), keys)
        });
        let names = self.sources.iter().map(|s| s.name.clone()).collect();
        let scans = self
            .sources
            .into_iter()
            .map(|source| Scan {
                heap: core.heap.clone(),
                table: source.relation,
                fields: source.fields,
                defaults: source.defaults,
                visibility: source.visibility,
                pages: source.pages,
                last_count: source.last_count,
                plan: None,
                snapshot: snapshot.clone(),
                pin: pin.clone(),
                frontier: core.applied,
                writer,
                page: 0,
                slot: 0,
                locked: None,
                candidates: None,
            })
            .collect();
        Join {
            outer_sort,
            physical,
            names,
            scans,
            keys: self.keys,
            plan: self.plan,
            held: vec![None; n],
            depth: 0,
            actual: vec![0; n + 1],
            analyze: self.analyze,
            report: None,
        }
    }
}

pub(crate) struct Join {
    pub(crate) outer_sort: Option<(sql::typed::Ordered, Vec<sql::typed::SortKey>)>,
    physical: Physical,
    names: Vec<String>,
    scans: Vec<Scan>,
    keys: Vec<sql::typed::Edge>,
    pub(crate) plan: sql::typed::Plan,
    held: Vec<Option<sql::Row>>,
    depth: usize,
    actual: Vec<u64>,
    analyze: bool,
    report: Option<usize>,
}

impl Join {
    // At most one scan pull per step. Yield at loop boundaries and never
    // fetch a candidate beyond the portal limit. No pin survives a pull.
    pub(crate) fn pull(&mut self, buffer: &mut [sql::Row]) -> Result<Option<usize>, Diagnostic> {
        let order = &self.physical.order;
        let size = order.len();
        if let Some(line) = self.report {
            if line > size {
                return Ok(Some(0));
            }
            let i = if line == 0 { size } else { order[line - 1] };
            let label = match line {
                0 => format!("Nested Loop expansions={}", self.physical.expansions),
                1 => format!("Outer Scan on {}", self.names[i]),
                _ => format!("Inner Scan on {}", self.names[i]),
            };
            buffer[0] = vec![sql::Scalar::Text(format!(
                "{label} estimated rows={} actual rows={}",
                self.physical.estimates[i], self.actual[i]
            ))];
            self.report = Some(line + 1);
            return Ok(Some(1));
        }
        let next = order[self.depth];
        let scan = &mut self.scans[next];
        let step = match &mut self.outer_sort {
            Some((sort, keys)) if self.depth == 0 => {
                sort.pull(keys, &mut buffer[..1], |dest| scan.pull_page(dest))
            }
            _ => scan.pull_page(&mut buffer[..1]),
        }?;
        let Some(n) = step else {
            return Ok(None);
        };
        if n == 0 {
            if self.depth > 0 {
                self.depth -= 1;
                self.held[order[self.depth]] = None;
                self.scans[next].page = 0;
                self.scans[next].slot = 0;
                return Ok(None);
            }
            if self.analyze {
                self.report = Some(0);
                return Ok(None);
            }
            return self.plan.drain_groups(buffer).map(Some);
        }
        self.actual[next] = self.actual[next].saturating_add(1);
        let candidate = std::mem::take(&mut buffer[0]);
        for (i, edge) in self.keys.iter().enumerate() {
            let (key, other, slot) = if next == edge.parent {
                (&candidate[edge.left], i + 1, edge.right)
            } else if next == i + 1 {
                (&candidate[edge.right], edge.parent, edge.left)
            } else {
                continue;
            };
            if *key == sql::Scalar::Null {
                return Ok(None);
            }
            if let Some(held) = &self.held[other]
                && !self.plan.matches_key(key, &held[slot])?
            {
                return Ok(None);
            }
        }
        if self.depth + 1 < size {
            self.held[next] = Some(candidate);
            self.depth += 1;
            return Ok(None);
        }
        let mut row = Vec::new();
        for (i, held) in self.held.iter().enumerate() {
            if i == next {
                row.extend_from_slice(&candidate);
            } else {
                row.extend_from_slice(held.as_ref().unwrap());
            }
        }
        let Some(output) = self.plan.consume(row)? else {
            return Ok(None);
        };
        self.actual[size] = self.actual[size].saturating_add(1);
        if self.analyze {
            return Ok(None);
        }
        buffer[0] = output;
        Ok(Some(1))
    }
}
