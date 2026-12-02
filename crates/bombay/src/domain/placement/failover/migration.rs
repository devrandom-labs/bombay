use crate::domain::durable::StreamVersion;

use super::super::{
    AuthorityView, Candidacy, Durability, FenceRefusal, Ownership, PlacementRefusal,
    PlacementRequest,
};
use super::{MigrationAttempt, SourceGate};

#[must_use]
#[derive(Debug)]
pub(crate) struct MigrationCutover<'attempt> {
    attempt: &'attempt MigrationAttempt,
}

pub(crate) enum QuiescenceProgress {
    Pending,
    Settled,
}

pub(crate) enum MigrationImage {
    Pending,
    Durable { version: StreamVersion },
    VolatileRecoverable,
}

/// One observation under the active freeze. The image follows the ordered
/// command fence and observation settlement.
pub(crate) struct Quiescence<'attempt> {
    pub attempt: &'attempt MigrationAttempt,
    pub gate: SourceGate<'attempt>,
    pub commands: QuiescenceProgress,
    pub observations: QuiescenceProgress,
    pub image: MigrationImage,
}

#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum QuiescenceRefusal {
    WrongAttempt,
    Gate(MigrationGateRefusal),
    CommandsPending,
    ObservationsPending,
    StatePending,
}

#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum MigrationGateRefusal {
    Open,
    Unavailable,
    WrongAttempt,
}

#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum MigrationStartRefusal {
    Fence(FenceRefusal),
    SameHolder,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MigrationRecovery {
    Durable { version: StreamVersion },
    VolatileRecoverable,
}

#[must_use]
#[derive(Debug)]
pub(crate) struct QuiescedMigration<'cutover> {
    attempt: &'cutover MigrationAttempt,
    recovery: MigrationRecovery,
}

#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum CutoverRefusal<'input> {
    Gate(MigrationGateRefusal),
    WrongTarget,
    WrongImageKind,
    Placement(PlacementRefusal<'input>),
}

/// The authority and gate belong to the same observation.
pub(crate) struct CutoverView<'view> {
    pub authority: AuthorityView<'view>,
    pub gate: SourceGate<'view>,
}

/// A proposed row and its exact handoff. The authority still has to commit it.
#[must_use]
#[derive(Debug)]
pub(crate) struct CutoverProposal<'cutover> {
    ownership: Ownership,
    attempt: &'cutover MigrationAttempt,
    recovery: MigrationRecovery,
}

impl<'attempt> MigrationCutover<'attempt> {
    pub(crate) fn begin(
        attempt: &'attempt MigrationAttempt,
        authority: &AuthorityView<'_>,
    ) -> Result<Self, MigrationStartRefusal> {
        authority
            .check(&attempt.source)
            .map_err(MigrationStartRefusal::Fence)?;
        if attempt.source.holder == attempt.target {
            return Err(MigrationStartRefusal::SameHolder);
        }
        Ok(Self { attempt })
    }

    /// The interpreter reports settlement and a final image under one freeze.
    pub(crate) fn quiesce(
        &self,
        proof: Quiescence<'_>,
    ) -> Result<QuiescedMigration<'attempt>, QuiescenceRefusal> {
        let Quiescence {
            attempt,
            gate,
            commands,
            observations,
            image,
        } = proof;
        if attempt != self.attempt {
            return Err(QuiescenceRefusal::WrongAttempt);
        }
        gate.check_frozen(self.attempt)
            .map_err(QuiescenceRefusal::Gate)?;
        let QuiescenceProgress::Settled = commands else {
            return Err(QuiescenceRefusal::CommandsPending);
        };
        let QuiescenceProgress::Settled = observations else {
            return Err(QuiescenceRefusal::ObservationsPending);
        };
        let recovery = match image {
            MigrationImage::Pending => return Err(QuiescenceRefusal::StatePending),
            MigrationImage::Durable { version } => MigrationRecovery::Durable { version },
            MigrationImage::VolatileRecoverable => MigrationRecovery::VolatileRecoverable,
        };
        Ok(QuiescedMigration {
            attempt: self.attempt,
            recovery,
        })
    }
}

impl SourceGate<'_> {
    fn check_frozen(&self, expected: &MigrationAttempt) -> Result<(), MigrationGateRefusal> {
        match self {
            Self::Frozen(attempt) if *attempt == expected => Ok(()),
            Self::Frozen(_) => Err(MigrationGateRefusal::WrongAttempt),
            Self::Open(_) => Err(MigrationGateRefusal::Open),
            Self::Unavailable => Err(MigrationGateRefusal::Unavailable),
        }
    }
}

impl<'cutover> QuiescedMigration<'cutover> {
    /// Target eligibility must come from the same observation as the cutover view.
    pub(crate) fn propose<'input>(
        &self,
        view: &CutoverView<'_>,
        target: Candidacy<'input>,
    ) -> Result<CutoverProposal<'cutover>, CutoverRefusal<'input>>
    where
        'cutover: 'input,
    {
        if matches!(view.authority, AuthorityView::Unavailable) {
            return Err(CutoverRefusal::Placement(PlacementRefusal::Fence(
                FenceRefusal::Unavailable,
            )));
        }
        view.gate
            .check_frozen(self.attempt)
            .map_err(CutoverRefusal::Gate)?;
        if target.candidate.holder != &self.attempt.target {
            return Err(CutoverRefusal::WrongTarget);
        }
        if !matches!(
            (self.recovery, target.policy.family.durability),
            (MigrationRecovery::Durable { .. }, Durability::Durable)
                | (MigrationRecovery::VolatileRecoverable, Durability::Volatile)
        ) {
            return Err(CutoverRefusal::WrongImageKind);
        }
        let ownership = view
            .authority
            .decide(PlacementRequest::Supersede {
                expected: &self.attempt.source,
                replacement: target,
            })
            .map_err(CutoverRefusal::Placement)?;
        Ok(CutoverProposal {
            ownership,
            attempt: self.attempt,
            recovery: self.recovery,
        })
    }
}

impl<'cutover> CutoverProposal<'cutover> {
    pub(crate) fn ownership(&self) -> &Ownership {
        &self.ownership
    }

    pub(crate) fn attempt(&self) -> &'cutover MigrationAttempt {
        self.attempt
    }

    pub(crate) fn recovery(&self) -> MigrationRecovery {
        self.recovery
    }
}
