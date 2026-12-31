//! The two rows of one store lease.
//!
//! The term row expires; whoever finds it absent or expired by the store's clock may claim
//! the lease. The fence row never expires and changes only when the lease is claimed, so
//! its revision names one tenure: renewing the term does not disturb the writes that are
//! conditioned on the fence.

use core::num::NonZeroU64;

use mnesis_store::bytes::Bytes;
use mnesis_store::table::{EntryExpiry, ExpectedEntry, TableBatchBuilder, TableKey, TableKeyError};

use crate::domain::placement::LeaseTerm;

/// Sorts every term row before every fence row, so either kind is one range.
const TERM: u8 = 0;
const FENCE: u8 = 1;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::durable) struct LeaseKeys {
    term: TableKey,
    fence: TableKey,
}

impl LeaseKeys {
    pub(in crate::durable) fn new(lease: &[u8]) -> Result<Self, TableKeyError> {
        let keyed = |kind| {
            let mut key = vec![kind];
            key.extend_from_slice(lease);
            TableKey::try_from_slice(&key)
        };
        Ok(Self {
            term: keyed(TERM)?,
            fence: keyed(FENCE)?,
        })
    }

    /// The prefix shared by the term rows of every lease that starts with `leases`.
    pub(in crate::durable) fn terms(leases: &[u8]) -> Vec<u8> {
        prefixed(TERM, leases)
    }

    /// As [`Self::terms`], for the fence rows.
    pub(in crate::durable) fn fences(leases: &[u8]) -> Vec<u8> {
        prefixed(FENCE, leases)
    }

    pub(in crate::durable) const fn fence(&self) -> &TableKey {
        &self.fence
    }

    pub(in crate::durable) const fn term(&self) -> &TableKey {
        &self.term
    }
}

fn prefixed(kind: u8, leases: &[u8]) -> Vec<u8> {
    let mut prefix = vec![kind];
    prefix.extend_from_slice(leases);
    prefix
}

/// Claim the lease for `holder`. The fence is put last, so the batch's last revision is the
/// fence of the last claim in it.
pub(in crate::durable) fn claim_lease(
    batch: &mut TableBatchBuilder,
    keys: &LeaseKeys,
    holder: &Bytes,
    term: LeaseTerm,
) {
    batch.expect(keys.term.clone(), ExpectedEntry::AbsentOrStoreExpired);
    batch.put_expiring(
        keys.term.clone(),
        holder.clone(),
        EntryExpiry::AfterMs(term.stored_ttl()),
    );
    batch.put(keys.fence.clone(), holder.clone(), None);
}

/// Extend the tenure that `fence` names. It also revives a term that expired while nobody
/// else claimed the lease.
pub(in crate::durable) fn renew_lease(
    batch: &mut TableBatchBuilder,
    keys: &LeaseKeys,
    held: &HeldTerm<'_>,
) {
    batch.expect(keys.fence.clone(), ExpectedEntry::Revision(held.fence));
    batch.put_expiring(
        keys.term.clone(),
        held.holder.clone(),
        EntryExpiry::AfterMs(held.term.stored_ttl()),
    );
}

/// What a renewal extends.
pub(in crate::durable) struct HeldTerm<'lease> {
    pub(in crate::durable) holder: &'lease Bytes,
    pub(in crate::durable) fence: NonZeroU64,
    pub(in crate::durable) term: LeaseTerm,
}

/// End the tenure that `fence` names, so the next claim need not wait for the term.
pub(in crate::durable) fn release_lease(
    batch: &mut TableBatchBuilder,
    keys: &LeaseKeys,
    fence: NonZeroU64,
) {
    batch.expect(keys.fence.clone(), ExpectedEntry::Revision(fence));
    batch.delete(keys.term.clone());
}
