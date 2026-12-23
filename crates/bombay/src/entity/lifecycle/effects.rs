//! The ordered effects one slot transition requests.

use core::ops::Add;

use super::SlotEffect;

/// Ordered monoidal collection of slot effects.
#[derive(Debug)]
pub struct SlotEffectBatch<Command, Endpoint, Lease>(EffectStorage<Command, Endpoint, Lease>);

#[derive(Debug)]
enum EffectStorage<Command, Endpoint, Lease> {
    Empty,
    One(SlotEffect<Command, Endpoint, Lease>),
    Many(Vec<SlotEffect<Command, Endpoint, Lease>>),
}

impl<Command, Endpoint, Lease> SlotEffectBatch<Command, Endpoint, Lease> {
    pub(super) fn one(effect: SlotEffect<Command, Endpoint, Lease>) -> Self {
        Self(EffectStorage::One(effect))
    }

    /// Borrow the ordered effects.
    #[must_use]
    pub fn as_slice(&self) -> &[SlotEffect<Command, Endpoint, Lease>] {
        match &self.0 {
            EffectStorage::Empty => &[],
            EffectStorage::One(effect) => core::slice::from_ref(effect),
            EffectStorage::Many(effects) => effects,
        }
    }

    /// Consume the batch and return its ordered effects.
    #[must_use]
    pub fn into_vec(self) -> Vec<SlotEffect<Command, Endpoint, Lease>> {
        match self.0 {
            EffectStorage::Empty => Vec::new(),
            EffectStorage::One(effect) => vec![effect],
            EffectStorage::Many(effects) => effects,
        }
    }

    /// Consume effects in declaration order without allocating for zero or one effect.
    pub fn for_each(self, mut interpret: impl FnMut(SlotEffect<Command, Endpoint, Lease>)) {
        match self.0 {
            EffectStorage::Empty => {}
            EffectStorage::One(effect) => interpret(effect),
            EffectStorage::Many(effects) => effects.into_iter().for_each(interpret),
        }
    }

    pub(super) fn push(&mut self, effect: SlotEffect<Command, Endpoint, Lease>) {
        match core::mem::replace(&mut self.0, EffectStorage::Empty) {
            EffectStorage::Empty => self.0 = EffectStorage::One(effect),
            EffectStorage::One(first) => self.0 = EffectStorage::Many(vec![first, effect]),
            EffectStorage::Many(mut effects) => {
                effects.push(effect);
                self.0 = EffectStorage::Many(effects);
            }
        }
    }
}

impl<Command, Endpoint, Lease> Extend<SlotEffect<Command, Endpoint, Lease>>
    for SlotEffectBatch<Command, Endpoint, Lease>
{
    fn extend<Effects: IntoIterator<Item = SlotEffect<Command, Endpoint, Lease>>>(
        &mut self,
        effects: Effects,
    ) {
        effects.into_iter().for_each(|effect| self.push(effect));
    }
}

impl<Command, Endpoint, Lease> FromIterator<SlotEffect<Command, Endpoint, Lease>>
    for SlotEffectBatch<Command, Endpoint, Lease>
{
    fn from_iter<Effects: IntoIterator<Item = SlotEffect<Command, Endpoint, Lease>>>(
        effects: Effects,
    ) -> Self {
        let mut batch = Self::default();
        batch.extend(effects);
        batch
    }
}

impl<Command, Endpoint, Lease> Default for SlotEffectBatch<Command, Endpoint, Lease> {
    fn default() -> Self {
        Self(EffectStorage::Empty)
    }
}

impl<Command, Endpoint, Lease> Add for SlotEffectBatch<Command, Endpoint, Lease> {
    type Output = Self;

    fn add(mut self, rhs: Self) -> Self::Output {
        rhs.for_each(|effect| self.push(effect));
        self
    }
}
