//! Connected inner equijoins. Binding fixes FROM order and validates equality.
//! Physical scan order is independent of projection layout.
use super::*;
mod search;

pub(super) struct Source {
    pub relation: Relation,
    pub fields: Vec<sql::Field>,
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
    expansions: usize,
    order: Vec<usize>,
    estimates: Vec<u64>,
}

// Keep strategy selection out of the SQL interface and executor.
fn search_budget(strategy: Option<&str>, n: usize) -> usize {
    match strategy {
        Some("greedy") => n * n,
        Some("beam") => n + 2 * n * (n - 1),
        Some("exact") => n * ((1 << n) - 1),
        _ => 512,
    }
}

#[test]
fn benchmark_budgets_cover_every_supported_join_size() {
    // Root plus one or two prefixes per intermediate depth. Exact
    // search reserves every proper subset in the dense graph.
    for (n, greedy, beam, exact) in [
        (2, 4, 6, 6),
        (3, 9, 15, 21),
        (4, 16, 28, 60),
        (5, 25, 45, 155),
        (6, 36, 66, 378),
        (7, 49, 91, 889),
        (8, 64, 120, 2040),
    ] {
        assert_eq!(search_budget(Some("greedy"), n), greedy);
        assert_eq!(search_budget(Some("beam"), n), beam);
        assert_eq!(search_budget(Some("exact"), n), exact);
        assert_eq!(search_budget(None, n), 512);
    }
}

fn search(inputs: &[Stats], keys: &[sql::typed::Edge]) -> Physical {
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
    let graph = search::Graph {
        adjacent,
        rows,
        scan_cost: inputs
            .iter()
            .map(|s| s.pages.saturating_mul(100).saturating_add(s.rows))
            .collect(),
        ordered: None,
        sort_cost: 0,
    };
    #[cfg(feature = "join-bench")]
    let strategy = option_env!("VEDB_JOIN_BENCH");
    #[cfg(not(feature = "join-bench"))]
    let strategy = None;
    let (plan, expansions) = graph.plan(search_budget(strategy, n));
    let order = plan.expect("connected join of at most eight inputs").order;
    let mut estimates = vec![0; n + 1];
    let mut mask = 0;
    for &i in &order {
        estimates[i] = graph.rows[mask].saturating_mul(inputs[i].rows);
        mask |= 1 << i;
    }
    estimates[n] = graph.rows[mask];
    Physical {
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
    pub(super) fn open(
        self,
        core: &Core,
        writer: Option<u64>,
        snapshot: Option<Arc<Snapshot>>,
    ) -> Join {
        let n = self.sources.len();
        let physical = search(
            &self.sources.iter().map(Source::stats).collect::<Vec<_>>(),
            &self.keys,
        );
        let names = self.sources.iter().map(|s| s.name.clone()).collect();
        let scans = self
            .sources
            .into_iter()
            .map(|source| Scan {
                heap: core.heap.clone(),
                table: source.relation,
                fields: source.fields,
                pages: source.pages,
                last_count: source.last_count,
                plan: None,
                snapshot: snapshot.clone(),
                frontier: core.applied,
                writer,
                page: 0,
                slot: 0,
                candidates: None,
            })
            .collect();
        Join {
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
        let Some(n) = self.scans[next].pull_page(&mut buffer[..1])? else {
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
