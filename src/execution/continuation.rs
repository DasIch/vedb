//! A statement resumes from its frozen selection. A selection can also
//! carry a pin that keeps its source alive across waits and proposal gates.
use std::sync::Arc;

#[derive(Default, Clone)]
pub(crate) struct Continuation {
    pub count: usize,
    pub copy_more: bool,
    pub candidates: Candidates,
}

impl Continuation {
    pub fn pending(&self) -> bool {
        self.copy_more || !self.candidates.as_slice().is_empty()
    }
}

// One frozen statement selection, shared by every provisional page.
// Only the cursor advances. A wide UPDATE must not copy the unconsumed
// tail on every proposal.
#[derive(Clone, Default)]
pub(crate) struct Candidates {
    selection: Selection,
    pub(crate) pin: Option<Arc<()>>,
    start: usize,
}

// Local row identities never enter the physical row-lock namespace.
#[derive(Clone, Default)]
enum Selection {
    #[default]
    Empty,
    Homes(Arc<[(usize, usize)]>),
    Local(Arc<[usize]>),
    Copy(Arc<crate::core::CopySource>),
}

impl Candidates {
    pub(crate) fn copy(source: Arc<crate::core::CopySource>) -> Self {
        Self {
            selection: Selection::Copy(source),
            ..Self::default()
        }
    }

    pub(crate) fn copy_source(&self) -> Option<&Arc<crate::core::CopySource>> {
        match &self.selection {
            Selection::Copy(source) => Some(source),
            _ => None,
        }
    }

    pub(crate) fn local(ids: Vec<usize>) -> Self {
        Self {
            selection: Selection::Local(ids.into()),
            ..Self::default()
        }
    }

    pub(crate) fn local_ids(&self) -> Option<&[usize]> {
        match &self.selection {
            Selection::Local(ids) => Some(ids),
            _ => None,
        }
    }

    pub fn new(homes: Vec<(usize, usize)>) -> Self {
        Self {
            selection: Selection::Homes(homes.into()),
            pin: None,
            start: 0,
        }
    }

    pub fn as_slice(&self) -> &[(usize, usize)] {
        match &self.selection {
            Selection::Homes(homes) => &homes[self.start..],
            _ => &[],
        }
    }

    pub fn skip(&self, n: usize) -> Self {
        Self {
            selection: self.selection.clone(),
            pin: self.pin.clone(),
            start: self.start + n,
        }
    }
}
