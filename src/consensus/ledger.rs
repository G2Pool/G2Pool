use super::*;
use imbl::{OrdMap, OrdSet, Vector};

#[derive(Clone, Copy)]
pub(crate) struct Contribution {
    pub id: Id,
    pub height: u64,
    #[cfg(test)]
    pub timestamp: u64,
    pub difficulty: u64,
    pub class: u8,
}

pub(crate) struct Frame {
    primary: Contribution,
    pub(super) uncles: Vec<Contribution>,
    pub parent: Option<Id>,
    pub(super) trace: Arc<Trace>,
    pub(super) checked_at: i64,
    pub(super) uncle_depth: u8,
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
    pub frames: Vector<Arc<Frame>>,
    spine: OrdMap<Id, Arc<Frame>>,
    seen: OrdSet<Id>,
    pub boundary: Option<Id>,
}

impl Ledger {
    pub fn contains(&self, id: &Id) -> bool {
        self.spine.contains_key(id)
    }

    pub(super) fn frame(&self, id: &Id) -> Option<&Arc<Frame>> {
        self.spine.get(id)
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
        other
            .ancestry()
            .position(|other| other == id)
            .map(|right| (left, right))
    }

    /// Link a known parent to the selected tip or to an intermediate live frame.
    pub fn continuation(
        &self,
        parents: &[Id],
        limit: usize,
        window: usize,
        low: u64,
    ) -> impl Iterator<Item = Id> + '_ {
        let parents: BTreeSet<_> = parents.iter().copied().collect();
        let end = if self
            .frames
            .front()
            .is_some_and(|frame| !parents.contains(&frame.id()))
            && parents.iter().any(|parent| self.contains_ancestor(parent))
        {
            let mut slots = window;
            self.frames
                .iter()
                .enumerate()
                .take_while(|(index, frame)| {
                    let count = frame.contributions().count();
                    let live = count <= slots && frame.height() >= low;
                    slots = slots.saturating_sub(count);
                    // One reply can bridge an older parent directly to the tip.
                    *index < limit || live
                })
                .position(|(_, frame)| frame.parent.is_some_and(|parent| parents.contains(&parent)))
                .map_or(0, |i| i + 1)
        } else {
            0
        };
        let count = limit.min(end);
        self.frames
            .iter()
            .skip(end - count)
            .take(count)
            .map(|frame| frame.id())
    }
    pub(super) fn receipt_count(&self) -> usize {
        self.seen.len()
    }
    pub fn full(&self, limit: usize, low: u64) -> BTreeSet<Id> {
        self.recent(limit, low).map(|entry| entry.id).collect()
    }
    #[cfg(test)]
    pub(super) fn trim(&mut self, limit: usize) {
        self.trim_for_score(limit, 0, 0);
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
    pub fn recent(&self, limit: usize, low: u64) -> impl Iterator<Item = &Contribution> {
        self.suffix(usize::MAX, limit, low)
    }
    fn suffix(&self, frames: usize, limit: usize, low: u64) -> impl Iterator<Item = &Contribution> {
        self.frames
            .iter()
            .take(frames)
            .flat_map(|frame| frame.contributions())
            .take(limit)
            .filter(move |entry| entry.height >= low)
    }
    #[cfg(test)]
    pub fn anchored_work(&self, low: u64) -> u128 {
        self.anchored_suffix_work(usize::MAX, low)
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

    #[cfg(test)]
    pub fn window_score(&self, limit: usize, low: u64) -> u128 {
        self.suffix_score(usize::MAX, limit, low)
    }
    #[cfg(test)]
    pub fn full_window_minimum(&self, limit: usize, low: u64) -> Option<Id> {
        let mut work = self.recent(limit, low).map(|entry| entry.id);
        let first = work.next()?;
        let (count, smallest) =
            work.fold((1, first), |(count, id), next| (count + 1, id.min(next)));
        (count == limit).then_some(smallest)
    }
    #[cfg(test)]
    pub fn suffix_score(&self, frames: usize, limit: usize, low: u64) -> u128 {
        self.suffix(frames, limit, low)
            .map(|entry| u128::from(entry.difficulty))
            .sum()
    }

    fn insert(&mut self, frame: &Arc<Frame>) -> Result<()> {
        let mut unique = BTreeSet::new();
        for entry in frame.contributions() {
            if self.seen.contains(&entry.id) || !unique.insert(entry.id) {
                return Err(Error::Invalid("duplicate contribution"));
            }
        }
        self.seen.extend(unique);
        self.spine.insert(frame.id(), frame.clone());
        Ok(())
    }
    pub fn append(&mut self, frame: Arc<Frame>) -> Result<()> {
        if self
            .frames
            .back()
            .is_some_and(|last| last.parent != Some(frame.id()) || frame.height() > last.height())
        {
            return Err(Error::Invalid("spine cycle/regression"));
        }
        self.insert(&frame)?;
        self.frames.push_back(frame);
        Ok(())
    }
    pub fn prepend(&mut self, frame: Arc<Frame>) -> Result<()> {
        let parent = self
            .frames
            .front()
            .map(|first| first.id())
            .or(self.boundary);
        if frame.parent != parent
            || self
                .frames
                .front()
                .is_some_and(|first| first.height() > frame.height())
        {
            return Err(Error::Invalid("spine cycle/regression"));
        }
        self.insert(&frame)?;
        self.frames.push_front(frame);
        Ok(())
    }
    fn undo(&mut self, frame: &Frame) {
        self.spine.remove(&frame.id());
        for entry in frame.contributions() {
            self.seen.remove(&entry.id);
        }
    }
    pub fn rewind_to(&mut self, id: Id) {
        while self.frames.front().is_some_and(|frame| frame.id() != id) {
            let frame = self.frames.pop_front().expect("nonempty ledger");
            self.undo(&frame);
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
                #[cfg(test)]
                timestamp: u64::try_from(work.job().timestamp)
                    .map_err(|_| Error::Invalid("share timestamp"))?,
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
            trace: Trace::join(self.traces.iter().cloned()),
            checked_at: self.view.now,
            uncle_depth: self.view.profile.uncle_depth(),
        }))
    }
}

#[cfg(test)]
#[path = "ledger_tests.rs"]
mod tests;
