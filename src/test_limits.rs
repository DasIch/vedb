// Fixture queries may yield or produce many batches before reaching EOF.
const MAX_STEPS: usize = 10_000;

// Exhaustion must fail the test, even when the expected rows were already seen.
pub(crate) fn query_steps() -> impl Iterator<Item = usize> {
    (0..).inspect(|&step| assert!(step < MAX_STEPS, "no EOF after {MAX_STEPS} query steps"))
}

pub(crate) fn retry<T>(query: &str, mut pull: impl FnMut() -> Option<T>) -> T {
    (0..MAX_STEPS)
        .find_map(|_| pull())
        .unwrap_or_else(|| panic!("no progress after {MAX_STEPS} pulls for {query}"))
}

#[test]
#[should_panic(expected = "no EOF after 10000 query steps")]
fn endless_batches_fail_at_the_limit() {
    // A finite source keeps the regression bounded even if the guard disappears.
    let mut batches = std::iter::repeat_n(1, MAX_STEPS);
    for _ in query_steps() {
        if batches.next().is_none() {
            break;
        }
    }
}

#[test]
#[should_panic(expected = "no progress after 10000 pulls for stalled scan")]
fn repeated_yields_fail_at_the_limit() {
    let mut remaining = MAX_STEPS;
    retry("stalled scan", || {
        remaining = remaining.checked_sub(1).expect("too many attempts");
        None::<()>
    });
}

#[test]
fn last_step_can_finish() {
    assert_eq!(query_steps().nth(MAX_STEPS - 1), Some(MAX_STEPS - 1));
    let mut attempts = 0;
    retry("slow scan", || {
        attempts += 1;
        (attempts == MAX_STEPS).then_some(())
    });
}
