//! Connected left-deep enumeration. The caller supplies cardinalities and scan costs.

use std::collections::{BTreeMap, btree_map::Entry};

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
    // When sorting is free, prefixes with the same subset have identical
    // continuation costs regardless of their first input.
    fn useful_order(&self) -> Option<usize> {
        self.ordered.filter(|_| self.sort_cost > 0)
    }

    fn extend(&self, prefix: &Plan, input: usize) -> Option<Plan> {
        let bit = 1u64 << input;
        if prefix.mask & bit != 0 || (prefix.mask != 0 && self.adjacent[input] & prefix.mask == 0) {
            return None;
        }
        let mut order = Vec::with_capacity(prefix.order.len() + 1);
        order.extend_from_slice(&prefix.order);
        order.push(input);
        let scans = self.rows[prefix.mask as usize];
        let mut plan = Plan {
            order,
            mask: prefix.mask | bit,
            cost: prefix
                .cost
                .saturating_add(scans.saturating_mul(self.scan_cost[input])),
        };
        if plan.order.len() == self.adjacent.len()
            && self.ordered.is_some()
            && self.ordered != plan.order.first().copied()
        {
            plan.cost = plan.cost.saturating_add(self.sort_cost);
        }
        Some(plan)
    }

    // A dense graph visits every proper subset (including the empty root).
    // An ordering adds one alternative for each non-singleton proper subset
    // containing the ordered input. Every retained prefix costs n attempts.
    pub(super) fn plan(&self, budget: usize) -> (Option<Plan>, usize) {
        let n = self.adjacent.len();
        if n == 0 || n > u64::BITS as usize || budget < n * n {
            return (None, 0);
        }
        let subsets = (1u128 << n) - 1;
        let extra = if self.useful_order().is_some() {
            (1u128 << (n - 1)).saturating_sub(2)
        } else {
            0
        };
        let width = if (subsets + extra) * n as u128 <= budget as u128 {
            None
        } else {
            // Reserve the root, then split the rest evenly across depths.
            Some((budget - n) / (n * (n - 1)))
        };
        self.search(width, budget)
    }

    // None selects dynamic programming. Width one is greedy.
    fn search(&self, width: Option<usize>, budget: usize) -> (Option<Plan>, usize) {
        let useful_order = self.useful_order();
        let is_ordered = |plan: &Plan| Some(plan.order[0]) == useful_order;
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
                        let ordered = is_ordered(&candidate);
                        match next.entry((candidate.mask, ordered)) {
                            Entry::Vacant(slot) => {
                                slot.insert(candidate);
                            }
                            Entry::Occupied(mut slot) if candidate < *slot.get() => {
                                slot.insert(candidate);
                            }
                            Entry::Occupied(_) => {}
                        }
                    }
                }
            }
            frontier = next.into_values().collect();
            frontier.sort();
            if let Some(limit) = width {
                // Only complete plans pay for sorting. Keep the cheapest
                // ordered prefix alive until then, without widening the
                // beam or changing the width-one greedy baseline.
                if limit > 1
                    && useful_order.is_some()
                    && let Some(index) = frontier.iter().position(is_ordered)
                    && index >= limit
                {
                    frontier.swap(limit - 1, index);
                }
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

#[test]
fn every_four_source_graph_matches_permutation_oracle() {
    // Enumerate all six undirected edges and all 24 permutations independently
    // of the planner's mask traversal, including disconnected graphs.
    let pairs = [(0, 1), (0, 2), (0, 3), (1, 2), (1, 3), (2, 3)];
    for bits in 0..64 {
        let mut edges = [[false; 4]; 4];
        let mut adjacent = vec![0; 4];
        for (i, (a, b)) in pairs.into_iter().enumerate() {
            if bits & (1 << i) != 0 {
                edges[a][b] = true;
                edges[b][a] = true;
                adjacent[a] |= 1 << b;
                adjacent[b] |= 1 << a;
            }
        }
        let mut graph = Graph {
            adjacent,
            scan_cost: vec![3, 17, 5, 121],
            rows: vec![1, 3, 17, 10, 5, 40, 9, 37, 121, 1, 2, 45, 17, 10, 11, 19],
            ordered: None,
            sort_cost: 5000,
        };
        for required in [None, Some(0), Some(1), Some(2), Some(3)] {
            graph.ordered = required;
            let mut legal = BTreeMap::new();
            for a in 0..4 {
                for b in 0..4 {
                    if !edges[a][b] {
                        continue;
                    }
                    for c in 0..4 {
                        if c == a || c == b || !(edges[a][c] || edges[b][c]) {
                            continue;
                        }
                        let d = 6 - a - b - c;
                        if !(edges[a][d] || edges[b][d] || edges[c][d]) {
                            continue;
                        }
                        let cost = graph.scan_cost[a]
                            + graph.rows[1 << a] * graph.scan_cost[b]
                            + graph.rows[(1 << a) + (1 << b)] * graph.scan_cost[c]
                            + graph.rows[15 - (1 << d)] * graph.scan_cost[d]
                            + if required.is_some_and(|r| r != a) {
                                graph.sort_cost
                            } else {
                                0
                            };
                        legal.insert(vec![a, b, c, d], cost);
                    }
                }
            }
            for width in [None, Some(1), Some(2), Some(3)] {
                let (plan, n) = graph.search(width, 512);
                assert!(n <= 512);
                assert_eq!(plan.is_none(), legal.is_empty());
                if let Some(plan) = plan {
                    assert_eq!(legal.get(&plan.order), Some(&plan.cost));
                    // Even the largest unsorted scan cost here is below
                    // the final sort charge. Any connected graph can start
                    // at the required input, regardless of its scan cost.
                    if width != Some(1)
                        && let Some(first) = required
                    {
                        assert_eq!(plan.order[0], first);
                    }
                    if width.is_none() {
                        assert_eq!(Some(&plan.cost), legal.values().min());
                    }
                }
            }
        }
    }
}

#[test]
fn budget_selects_exact_beam_and_greedy_search() {
    let mut graph = Graph {
        adjacent: vec![14, 13, 11, 7],
        scan_cost: vec![11, 5, 3, 7],
        rows: vec![1; 16],
        ordered: None,
        sort_cost: 100,
    };
    assert_eq!(graph.plan(15), (None, 0));
    for (budget, width) in [(16, Some(1)), (28, Some(2)), (60, None)] {
        assert_eq!(graph.plan(budget), graph.search(width, budget));
    }
    graph.ordered = Some(0);
    assert_eq!(graph.plan(84), (graph.exhaustive(empty()), 84));
    for budget in 16..84 {
        let (plan, attempts) = graph.plan(budget);
        assert!(plan.is_some() && attempts <= budget);
        assert_eq!(graph.plan(budget), (plan, attempts));
    }
}

#[test]
fn beam_compares_retained_ordering_with_sorting_at_completion() {
    let mut graph = Graph {
        adjacent: vec![6, 5, 3],
        scan_cost: vec![1, 2, 10],
        rows: vec![1, 1, 1, 1, 2, 1, 1, 1],
        ordered: Some(2),
        sort_cost: 2,
    };
    // Starting at 2 costs 14. Starting at 0 costs 13 plus a sort.
    let (plan, attempts) = graph.plan(15);
    assert_eq!(attempts, 15);
    assert_eq!(plan.unwrap().order, [2, 0, 1]);
    assert_eq!(graph.plan(9).0.unwrap().order, [0, 1, 2]);

    // At equal cost the ordinary lexicographic tiebreaker still wins.
    graph.sort_cost = 1;
    assert_eq!(graph.plan(15).0.unwrap().order, [0, 1, 2]);
}

#[test]
fn free_sort_does_not_displace_a_cheaper_beam_prefix() {
    let graph = Graph {
        adjacent: vec![6, 5, 3],
        scan_cost: vec![1, 2, 10],
        rows: vec![1, 2, 1, 10, 2, 1, 1, 1],
        ordered: Some(2),
        sort_cost: 0,
    };
    // [1, 2] needs the second beam slot. Starting at 2 costs more
    // and saves nothing when the final sort is free.
    let (plan, attempts) = graph.plan(15);
    assert_eq!(attempts, 15);
    assert_eq!(plan.unwrap().order, [1, 2, 0]);
}

#[test]
fn free_sort_does_not_consume_an_extra_state_per_subset() {
    let mut graph = Graph {
        adjacent: vec![14, 13, 11, 7],
        scan_cost: vec![10, 4, 5, 6],
        rows: vec![1; 16],
        ordered: None,
        sort_cost: 0,
    };
    // 60 attempts cover all proper subsets on four inputs.
    for budget in 16..=60 {
        graph.ordered = None;
        let baseline = graph.plan(budget);
        for first in 0..4 {
            graph.ordered = Some(first);
            assert_eq!(
                graph.plan(budget),
                baseline,
                "budget={budget} first={first}"
            );
        }
    }
}
