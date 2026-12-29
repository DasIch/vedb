//! Two-input inner equijoin. Binding fixes FROM order and validates equality.
//! Search only chooses which input to restart, never the projection layout.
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
    outer: usize,
    // Total tuples across rescans, indexed by logical input, then join.
    estimates: [u64; 3],
}

fn estimate(inputs: &[Stats; 2], outer: usize) -> Physical {
    let mut estimates = [inputs[0].rows, inputs[1].rows, 0];
    estimates[1 - outer] = inputs[0].rows.saturating_mul(inputs[1].rows);
    // One percent equality selectivity in the absence of distinct counts.
    estimates[2] = estimates[1 - outer].div_ceil(100);
    Physical {
        outer,
        estimates,
        expansions: 0,
    }
}

fn search(inputs: &[Stats; 2]) -> Physical {
    // One page costs 100 tuple visits. The inner scan is restarted once
    // per outer tuple. Neither input currently promises useful ordering.
    let graph = search::Graph {
        adjacent: vec![2, 1],
        scan_cost: inputs
            .iter()
            .map(|s| s.pages.saturating_mul(100).saturating_add(s.rows))
            .collect(),
        rows: vec![
            1,
            inputs[0].rows,
            inputs[1].rows,
            estimate(inputs, 0).estimates[2],
        ],
        ordered: None,
        sort_cost: 0,
    };
    // Two roots and two attempts per root, including self edges.
    let (plan, expansions) = graph.search(None, 6);
    let mut physical = estimate(inputs, plan.expect("connected two-input join").order[0]);
    physical.expansions = expansions;
    physical
}

pub(super) struct Logical {
    pub sources: [Source; 2],
    pub keys: [usize; 2],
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
        let physical = search(&self.sources.each_ref().map(Source::stats));
        let names = self.sources.each_ref().map(|s| s.name.clone());
        let scans = self.sources.map(|source| Scan {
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
        });
        Join {
            physical,
            names,
            scans,
            keys: self.keys,
            plan: self.plan,
            outer: None,
            actual: [0; 3],
            analyze: self.analyze,
            report: None,
        }
    }
}

pub(crate) struct Join {
    physical: Physical,
    names: [String; 2],
    scans: [Scan; 2],
    keys: [usize; 2],
    pub(crate) plan: sql::typed::Plan,
    outer: Option<sql::Row>,
    actual: [u64; 3],
    analyze: bool,
    report: Option<usize>,
}

impl Join {
    // At most one scan pull per step. Yield at loop boundaries and never
    // fetch a candidate beyond the portal limit. No pin survives a pull.
    pub(crate) fn pull(&mut self, buffer: &mut [sql::Row]) -> Result<Option<usize>, Diagnostic> {
        let outer = self.physical.outer;
        let inner = 1 - outer;
        if let Some(line) = self.report {
            if line == 3 {
                return Ok(Some(0));
            }
            let i = [2, outer, inner][line];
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
        let next = if self.outer.is_none() { outer } else { inner };
        let Some(n) = self.scans[next].pull_page(&mut buffer[..1])? else {
            return Ok(None);
        };
        if n == 0 {
            if next == inner {
                self.outer = None;
                self.scans[inner].page = 0;
                self.scans[inner].slot = 0;
                return Ok(None);
            }
            if self.analyze {
                self.report = Some(0);
                return Ok(None);
            }
            return self.plan.drain_groups(buffer).map(Some);
        }
        self.actual[next] = self.actual[next].saturating_add(1);
        let mut row = std::mem::take(&mut buffer[0]);
        let key = &row[self.keys[next]];
        if *key == sql::Scalar::Null {
            return Ok(None);
        }
        let Some(held) = self.outer.as_ref() else {
            self.outer = Some(row);
            return Ok(None);
        };
        if !self.plan.matches_key(key, &held[self.keys[outer]])? {
            return Ok(None);
        }
        if outer == 0 {
            row.splice(..0, held.iter().cloned());
        } else {
            row.extend_from_slice(held);
        }
        let Some(output) = self.plan.consume(row)? else {
            return Ok(None);
        };
        self.actual[2] = self.actual[2].saturating_add(1);
        if self.analyze {
            return Ok(None);
        }
        buffer[0] = output;
        Ok(Some(1))
    }
}
