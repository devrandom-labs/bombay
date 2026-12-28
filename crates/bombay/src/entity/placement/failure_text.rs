//! How a grant-gated failure reads in an error message.

use core::error::Error;
use core::fmt;

use super::GrantDisposition;
use crate::ports::placement::{PlacementGrant, PriorRefusal, VolatileRefusal};

pub(super) struct DispositionText<'grant, PortError>(
    pub(super) &'grant GrantDisposition<PortError>,
)
where
    PortError: Error + Send + Sync + 'static;

impl<PortError> fmt::Display for DispositionText<'_, PortError>
where
    PortError: Error + Send + Sync + 'static,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            GrantDisposition::Released => formatter.write_str("the grant was released"),
            GrantDisposition::ReleaseFailed(err) => {
                write!(formatter, "the grant release failed: {err}")
            }
            GrantDisposition::Retained(_) => formatter.write_str("the grant is retained"),
        }
    }
}

pub(super) struct PriorRefusalText<'refusal>(pub(super) &'refusal PriorRefusal);

impl fmt::Display for PriorRefusalText<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            PriorRefusal::Unavailable => formatter.write_str("the authority row is unavailable"),
            PriorRefusal::WrongScope => {
                formatter.write_str("the authority row is for another scope")
            }
            PriorRefusal::Occupied { lease, expires_at } => write!(
                formatter,
                "a live lease at epoch {:?} holds the scope until {expires_at:?}",
                lease.epoch
            ),
        }
    }
}

pub(super) struct VolatileRefusalText(pub(super) VolatileRefusal);

impl fmt::Display for VolatileRefusalText {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            VolatileRefusal::WrongScope => formatter.write_str("the prior is for another scope"),
            VolatileRefusal::SameHolder => formatter.write_str("the prior holder is this host"),
            VolatileRefusal::AuthorityConflict => {
                formatter.write_str("the authority history conflicts")
            }
            VolatileRefusal::PriorLeaseUnresolved => {
                formatter.write_str("the prior lease is not proven lost")
            }
            VolatileRefusal::ReplacementEpoch => formatter.write_str(
                "the authority row no longer permits the replacement grant \
                     (superseded, lapsed, or out of sequence)",
            ),
            VolatileRefusal::ReplacementFence(fence) => {
                write!(formatter, "the replacement grant is fenced: {fence:?}")
            }
            VolatileRefusal::WrongLossEvidence => {
                formatter.write_str("the loss evidence names another claim")
            }
        }
    }
}

pub(super) struct RetainedText<'grant>(pub(super) Option<&'grant PlacementGrant>);

impl fmt::Display for RetainedText<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.map_or(Ok(()), |grant| {
            write!(
                formatter,
                "; the issued grant at epoch {:?} is retained",
                grant.claim().epoch
            )
        })
    }
}
