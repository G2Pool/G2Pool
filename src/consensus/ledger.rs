use super::*;
use std::collections::{HashMap, HashSet, VecDeque};

#[derive(Clone, Copy)]
pub(crate) struct Contribution {
    pub id: Id,
    pub height: u64,
    pub difficulty: u64,
    pub class: u8,
}

pub(crate) struct Frame {
    primary: Contribution,
    pub(super) uncles: Vec<Contribution>,
    pub parent: Option<Id>,
    pub(super) keys: BTreeSet<Key>,
}
impl Frame {
    pub fn id(&self) -> Id {
        self.primary.id
    }
    pub fn height(&self) -> u64 {
        self.primary.height
    }
    pub fn contributions(&self) -> impl Iterator<Item = &Contribution> {
        std::iter::once(&self.primary).chain(self.uncles.iter())
    }
}

#[derive(Default, Clone)]
pub(crate) struct Ledger {
    pub frames: VecDeque<Arc<Frame>>,
    spine: HashMap<Id, usize>,
    seen: HashSet<Id>,
    pub boundary: Option<Id>,
}

impl Ledger {
    pub fn contains(&self, id: &Id) -> bool {
        self.spine.contains_key(id)
    }

    pub(super) fn frame(&self, id: &Id) -> Option<&Arc<Frame>> {
        self.frames.get(*self.spine.get(id)?)
    }

    pub fn contains_ancestor(&self, id: &Id) -> bool {
        self.contains(id) || self.boundary == Some(*id)
    }

    pub fn ancestry(&self) -> impl Iterator<Item = Id> + '_ {
        self.frames
            .iter()
            .map(|frame| frame.id())
            .chain(self.boundary)
    }

    /// Positions of the newest common primary, including retained boundaries.
    pub fn common_primary(&self, other: &Self) -> Option<(usize, usize)> {
        let (left, id) = self
            .ancestry()
            .enumerate()
            .find(|(_, id)| other.contains_ancestor(id))?;
        let right = other.spine.get(&id).copied().unwrap_or(other.frames.len());
        Some((left, right))
    }

    pub(super) fn receipt_count(&self) -> usize {
        self.seen.len()
    }
    pub fn full(&self, limit: usize, low: u64) -> BTreeSet<Id> {
        self.recent(limit, low).map(|entry| entry.id).collect()
    }
    pub(super) fn trim_for_score(&mut self, window: usize, score_low: u64, score_limit: usize) {
        while let Some(frame) = self.frames.back() {
            let preceding = self.seen.len() - frame.contributions().count();
            if preceding < window || (preceding < score_limit && frame.height() >= score_low) {
                break;
            }
            let frame = self.frames.pop_back().expect("nonempty ledger");
            self.boundary = Some(frame.id());
            self.undo(&frame);
        }
    }

    /// Borrow the retained ancestry starting at `id`, with the same receipt
    /// limits and boundary as a fresh traversal from that primary.
    pub(super) fn suffix_for_score(
        &self,
        id: Id,
        window: usize,
        score_low: u64,
        score_limit: usize,
    ) -> Option<(
        impl DoubleEndedIterator<Item = &Arc<Frame>> + ExactSizeIterator + Clone + '_,
        Option<Id>,
    )> {
        let start = *self.spine.get(&id)?;
        let mut end = start;
        let mut receipts = 0;
        for frame in self.frames.range(start..) {
            if receipts >= window && (frame.height() < score_low || receipts >= score_limit) {
                break;
            }
            receipts += frame.contributions().count();
            end += 1;
        }
        let boundary = self
            .frames
            .get(end)
            .map(|frame| frame.id())
            .or(self.boundary);
        Some((self.frames.range(start..end), boundary))
    }

    pub fn recent(&self, limit: usize, low: u64) -> impl Iterator<Item = &Contribution> {
        self.frames
            .iter()
            .flat_map(|frame| frame.contributions())
            .take(limit)
            .filter(move |entry| entry.height >= low)
    }
    pub fn anchored_suffix_work(&self, frames: usize, low: u64) -> u128 {
        self.frames
            .iter()
            .take(frames)
            .take_while(|frame| frame.height() >= low)
            .flat_map(|frame| frame.contributions())
            .filter_map(|entry| {
                let distance = entry.height.checked_sub(low)?;
                Some(u128::from(entry.difficulty) * native::Profile::score_weight(distance))
            })
            .sum()
    }

    pub fn append(&mut self, frame: Arc<Frame>) -> Result<()> {
        if self
            .frames
            .back()
            .is_some_and(|last| last.parent != Some(frame.id()) || frame.height() > last.height())
        {
            return Err(Error::Invalid("spine cycle/regression"));
        }
        let mut unique = HashSet::new();
        for entry in frame.contributions() {
            if self.seen.contains(&entry.id) || !unique.insert(entry.id) {
                return Err(Error::Invalid("duplicate contribution"));
            }
        }
        self.seen.extend(unique);
        self.spine.insert(frame.id(), self.frames.len());
        self.frames.push_back(frame);
        Ok(())
    }
    fn undo(&mut self, frame: &Frame) {
        self.spine.remove(&frame.id());
        for entry in frame.contributions() {
            self.seen.remove(&entry.id);
        }
    }
}

impl<S: Source> Validator<'_, '_, S> {
    pub(super) fn frame(&mut self, core: Arc<Work>) -> Result<Arc<Frame>> {
        let uncles = self.uncles(&core)?;
        let parent = self.parent(&core)?.map(|work| work.id());
        let contribution = |work: &Work, class| -> Result<Contribution> {
            Ok(Contribution {
                id: work.id(),
                height: work.job().anchor.height,
                difficulty: work.job().difficulty,
                class,
            })
        };
        Ok(Arc::new(Frame {
            primary: contribution(&core, 0)?,
            uncles: uncles
                .iter()
                .map(|work| contribution(work, 1))
                .collect::<Result<Vec<_>>>()?,
            parent,
            keys: std::mem::take(&mut self.keys),
        }))
    }
}

#[cfg(test)]
#[path = "ledger_tests.rs"]
mod tests;
