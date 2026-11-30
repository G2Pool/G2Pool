use crate::{codec::Id, native::RetargetEvidence, objects::Key};
use std::{
    collections::HashSet,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct TraceId(u64);

static NEXT_TRACE_ID: AtomicU64 = AtomicU64::new(1);

pub(super) struct Trace {
    id: TraceId,
    kind: TraceKind,
}

pub(super) enum TraceKind {
    Object(Key, Id),
    Target(Id, RetargetEvidence),
    // Retarget evidence for a new child, starting at this parent.
    History(Id, RetargetEvidence),
    All(Box<[Arc<Trace>]>),
}

impl Trace {
    fn new(kind: TraceKind) -> Arc<Self> {
        let id = TraceId(NEXT_TRACE_ID.fetch_add(1, Ordering::Relaxed));
        Arc::new(Self { id, kind })
    }
    pub(super) fn id(&self) -> TraceId {
        self.id
    }
    pub(super) fn kind(&self) -> &TraceKind {
        &self.kind
    }
    pub(super) fn leaf(key: Key, digest: Id) -> Arc<Self> {
        Self::new(TraceKind::Object(key, digest))
    }
    pub(super) fn target(id: Id, evidence: RetargetEvidence) -> Arc<Self> {
        Self::new(TraceKind::Target(id, evidence))
    }
    pub(super) fn history(id: Id, evidence: RetargetEvidence) -> Arc<Self> {
        Self::new(TraceKind::History(id, evidence))
    }
    pub(super) fn join(children: impl IntoIterator<Item = Arc<Self>>) -> Arc<Self> {
        let mut seen = HashSet::new();
        let children = children
            .into_iter()
            .filter(|child| seen.insert(child.id()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self::new(TraceKind::All(children))
    }
}
