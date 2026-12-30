//! Only a single collated text field is admitted. Fold comparisons that
//! depend on it, leaving literal-only subexpressions and returned bytes alone.
use super::*;
use std::ops::Bound as Limit;

impl Bound {
    fn collate(&mut self) -> bool {
        match self {
            Self::Slot(_) => true,
            Self::Negate(x, _)
            | Self::Abs(x, _)
            | Self::Cast(x, ..)
            | Self::Is(x, ..)
            | Self::Not(x) => x.collate(),
            Self::Binary(op, a, b) => {
                let depends = a.collate() | b.collate();
                if depends && matches!(op, Op::Eq | Op::Ne | Op::Lt | Op::Le | Op::Gt | Op::Ge) {
                    for side in [a, b] {
                        let term = std::mem::replace(&mut **side, Self::Literal(Scalar::Null));
                        **side = Self::AsciiKey(Box::new(term));
                    }
                }
                depends
            }
            _ => false,
        }
    }
}

impl Plan {
    pub(crate) fn fold_ascii(&mut self) -> Result<(), Diagnostic> {
        if self.groups.is_some() {
            return Err(error("0A000", "grouping collated keys is unsupported"));
        }
        for key in &mut self.order {
            key.fold_ascii = true;
        }
        for expr in self.projection.iter_mut().chain(&mut self.filter) {
            expr.collate();
        }
        Ok(())
    }

    pub(crate) fn text_range(&self) -> Option<(Limit<String>, Limit<String>)> {
        use Limit::*;
        let Bound::Binary(op, a, b) = self.filter.as_ref()? else {
            return None;
        };
        let (a, b, fold) = match (&**a, &**b) {
            (Bound::AsciiKey(l), Bound::AsciiKey(r)) => (&**l, &**r, true),
            (l, r) => (l, r, false),
        };
        let (key, reverse) = match (a, b) {
            (Bound::Slot(0), Bound::Literal(Scalar::Text(s))) => (s, false),
            (Bound::Literal(Scalar::Text(s)), Bound::Slot(0)) => (s, true),
            _ => return None,
        };
        let n = if fold {
            key.to_ascii_lowercase()
        } else {
            key.clone()
        };
        Some(match (op, reverse) {
            (Op::Eq, _) => (Included(n.clone()), Included(n)),
            (Op::Ge, false) | (Op::Le, true) => (Included(n), Unbounded),
            (Op::Gt, false) | (Op::Lt, true) => (Excluded(n), Unbounded),
            (Op::Le, false) | (Op::Ge, true) => (Unbounded, Included(n)),
            (Op::Lt, false) | (Op::Gt, true) => (Unbounded, Excluded(n)),
            _ => return None,
        })
    }
}

#[test]
fn collation_tracks_field_dependencies_under_negation() {
    let literal = |s: &str| Bound::Literal(Scalar::Text(s.into()));
    let compare = |a, b| Bound::Binary(Op::Eq, Box::new(a), Box::new(b));
    let row = [Scalar::Text("A".into())];
    let mut negated = Bound::Not(Box::new(compare(Bound::Slot(0), literal("a"))));
    assert!(negated.collate());
    assert_eq!(negated.eval(&row).unwrap(), Scalar::Bool(false));

    let mut constant = compare(literal("A"), literal("a"));
    assert!(!constant.collate());
    assert_eq!(constant.eval(&row).unwrap(), Scalar::Bool(false));

    // Both sides depend on the same field in a self-comparison.
    let mut repeated = compare(Bound::Slot(0), Bound::Slot(0));
    assert!(repeated.collate());
    let Bound::Binary(_, left, right) = repeated else {
        panic!()
    };
    for side in [left, right] {
        assert_eq!(side.eval(&row).unwrap(), Scalar::Text("a".into()));
    }
}
