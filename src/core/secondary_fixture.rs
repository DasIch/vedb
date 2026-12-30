//! A changed key moves one unread row from a duplicate pair into another.
use super::*;

pub(crate) const RANGE: &str = "select id from t where k>=46";

pub(crate) fn setup(mut execute: impl FnMut(&str)) {
    execute("create table t(k int,id int,v text)");
    for n in 0..96 {
        execute(&format!("insert into t values({},{n},'a')", n / 2));
    }
}

pub(crate) fn relocate() -> String {
    format!("update t set k=9,v='{}' where id=94", "x".repeat(3000))
}

fn first_row(set: &mut ResultSet, first: i32) -> Option<&[bool]> {
    let mut one = [0];
    assert_eq!(set.pull(&mut one).unwrap(), 1);
    assert_eq!(one, [first]);
    let Rows::Scan(scan) = &set.rows else {
        panic!()
    };
    scan.candidates.as_deref()
}

pub(crate) fn indexed(mut set: ResultSet, first: i32) -> ResultSet {
    let candidates = first_row(&mut set, first).expect("secondary scan");
    assert!(candidates.contains(&false), "expected a skipped home");
    set
}

pub(crate) fn check(mut query: impl FnMut(&str) -> ResultSet, moved: bool) {
    for (predicate, expected) in [
        (
            ">=46",
            if moved {
                &[92, 93, 95][..]
            } else {
                &[92, 93, 94, 95]
            },
        ),
        ("=9", if moved { &[18, 19, 94][..] } else { &[18, 19] }),
    ] {
        let mut heap = query(&format!("select id from t where k+0{predicate}"));
        assert!(first_row(&mut heap, expected[0]).is_none());
        assert_eq!(heap.collect_rows(), expected[1..]);
        let scan = query(&format!("select id from t where k{predicate}"));
        assert_eq!(indexed(scan, expected[0]).collect_rows(), expected[1..]);
    }
}
