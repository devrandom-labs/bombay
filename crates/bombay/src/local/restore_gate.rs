//! Restore readiness check against the retained authority (`FAIL-09`, `C-09`).

use crate::ports::placement::{
    OwnedRestoreSnapshot, RestoreGateError, RestoreReadiness, RetainedRestoreAuthority,
};

/// Check `snapshot` against `authority`'s retained marks (`C-09`).
///
/// # Errors
/// [`RestoreGateError::Retained`] when `authority` fails, and
/// [`RestoreGateError::Refused`] when any mark differs or history is not reconciled.
pub async fn verify_restore<Authority: RetainedRestoreAuthority>(
    authority: &Authority,
    snapshot: &OwnedRestoreSnapshot,
) -> Result<RestoreReadiness, RestoreGateError<Authority::Error>> {
    let retained = authority
        .retained(snapshot)
        .await
        .map_err(RestoreGateError::Retained)?;
    snapshot
        .readiness(&retained)
        .map_err(RestoreGateError::Refused)
}
