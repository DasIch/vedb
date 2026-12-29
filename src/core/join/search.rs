//! Connected left-deep enumeration. The caller supplies cardinalities and scan costs.
//! The executor currently supports two sources only.
use std::collections::BTreeMap;

pub(super) struct Graph {
    pub adjacent: Vec<u64>,
    pub scan_cost: Vec<u64>,
    // Estimated output cardinality by subset, independent of join order.
    pub rows: Vec<u64>,
    pub ordered: Option<usize>,
    pub sort_cost: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct Plan {
    cost: u64,
    pub order: Vec<usize>,
    mask: u64,
}

impl Graph {
    fn extend(&self, prefix: &Plan, input: usize) -> Option<Plan> {
        let bit = 1u64 << input;
        if prefix.mask & bit != 0 || (prefix.mask != 0 && self.adjacent[input] & prefix.mask == 0) {
            return None;
        }
        let mut plan = prefix.clone();
        plan.order.push(input);
        plan.mask |= bit;
        let scans = self.rows[prefix.mask as usize];
        plan.cost = plan
            .cost
            .saturating_add(scans.saturating_mul(self.scan_cost[input]));
        if plan.order.len() == self.adjacent.len()
            && self.ordered.is_some()
            && self.ordered != plan.order.first().copied()
        {
            plan.cost = plan.cost.saturating_add(self.sort_cost);
        }
        Some(plan)
    }

    // None selects dynamic programming. Width one is greedy.
    pub(super) fn search(&self, width: Option<usize>, budget: usize) -> (Option<Plan>, usize) {
        let mut frontier = vec![empty()];
        let mut expanded = 0;
        for _ in 0..self.adjacent.len() {
            let mut next = BTreeMap::<_, Plan>::new();
            for plan in frontier {
                for input in 0..self.adjacent.len() {
                    if expanded == budget {
                        return (None, expanded);
                    }
                    expanded += 1;
                    if let Some(candidate) = self.extend(&plan, input) {
                        let ordered = candidate.order.first().copied() == self.ordered;
                        let entry = next
                            .entry((candidate.mask, ordered))
                            .or_insert_with(|| candidate.clone());
                        if candidate < *entry {
                            *entry = candidate;
                        }
                    }
                }
            }
            frontier = next.into_values().collect();
            frontier.sort();
            if let Some(limit) = width {
                frontier.truncate(limit);
            }
        }
        (frontier.into_iter().next(), expanded)
    }

    #[cfg(test)]
    fn exhaustive(&self, plan: Plan) -> Option<Plan> {
        if plan.order.len() == self.adjacent.len() {
            return Some(plan);
        }
        (0..self.adjacent.len())
            .filter_map(|i| self.extend(&plan, i))
            .filter_map(|child| self.exhaustive(child))
            .min()
    }
}

fn empty() -> Plan {
    Plan {
        cost: 0,
        order: vec![],
        mask: 0,
    }
}

#[test]
fn compare_search_error_under_identical_cardinalities() {
    for ordered in [None, Some(2)] {
        let graph = Graph {
            scan_cost: vec![2, 10, 300, 17],
            adjacent: vec![6, 13, 11, 6],
            rows: vec![1, 2, 10, 90, 300, 3, 5, 6, 17, 7, 40, 100, 5, 12, 4, 8],
            ordered,
            sort_cost: 100_000,
        };
        let best = graph.exhaustive(empty()).unwrap();
        if let Some(first) = ordered {
            assert_eq!(best.order[0], first);
        }
        for width in [None, Some(1), Some(3)] {
            let (plan, n) = graph.search(width, 512);
            let plan = plan.unwrap();
            assert_eq!(graph.search(width, n), (Some(plan.clone()), n));
            assert_eq!(graph.search(width, n - 1), (None, n - 1));
            assert!(plan >= best);
            if width.is_none() {
                assert_eq!(plan, best);
            }
            eprintln!(
                "{ordered:?} width={width:?} expanded={n} excess_cost={}",
                plan.cost - best.cost
            );
        }
    }
}
