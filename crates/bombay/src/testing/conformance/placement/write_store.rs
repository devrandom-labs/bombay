//! The epoch-fenced store that the portable `PLACE-07` law writes to.

use crate::ports::placement::OwnershipEpoch;

#[derive(Debug, Default)]
pub(super) struct EpochFencedWriteStore {
    current_epoch: Option<OwnershipEpoch>,
    pub(super) applied_values: Vec<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum WriteFenceRejection {
    NonMonotonicTransfer {
        current: Option<OwnershipEpoch>,
        offered: OwnershipEpoch,
    },
    StaleEpoch {
        current: Option<OwnershipEpoch>,
        offered: OwnershipEpoch,
    },
}

impl EpochFencedWriteStore {
    pub(super) fn transfer_authority(
        &mut self,
        next: OwnershipEpoch,
    ) -> Result<(), WriteFenceRejection> {
        if let Some(current) = self.current_epoch
            && next <= current
        {
            return Err(WriteFenceRejection::NonMonotonicTransfer {
                current: Some(current),
                offered: next,
            });
        }
        self.current_epoch = Some(next);
        Ok(())
    }

    pub(super) fn commit_guarded(
        &mut self,
        epoch: OwnershipEpoch,
        value: u64,
    ) -> Result<(), WriteFenceRejection> {
        if self.current_epoch != Some(epoch) {
            return Err(WriteFenceRejection::StaleEpoch {
                current: self.current_epoch,
                offered: epoch,
            });
        }
        self.applied_values.push(value);
        Ok(())
    }
}
