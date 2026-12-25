use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::testing::sim::LinkState;

use super::actor::AttemptId;

/// Actions of one deletable group share `id / GROUP_STRIDE`.
pub(super) const GROUP_STRIDE: u32 = 32;
/// Labels at or above this value belong to the runner's horizon reads.
pub(super) const HORIZON: u32 = 1 << 20;
pub(super) const ACTION_LIMIT: usize = 64;
pub(super) const HOST_LIMIT: u32 = 4;
/// Virtual instants stay far enough below `Duration::MAX` for any fixture deadline.
pub(super) const TIME_LIMIT: Duration = Duration::from_secs(1 << 32);

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub(super) struct ActionId(pub(super) u32);

impl ActionId {
    pub(super) const fn group(self) -> u32 {
        self.0 / GROUP_STRIDE
    }

    pub(super) const fn authored(self) -> bool {
        self.0 < HORIZON
    }
}

/// The boot of `host` that the authored `Start` action `started_by` produced.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) struct BootRef {
    pub(super) host: u32,
    pub(super) started_by: ActionId,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Attempt {
    pub(super) id: AttemptId,
    pub(super) from: BootRef,
    pub(super) route: BootRef,
    pub(super) target: BootRef,
    pub(super) sequence: u64,
}

/// One physical copy: the sending action and a copy number that is zero for the original.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) struct PacketLabel {
    pub(super) send: ActionId,
    pub(super) copy: u16,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum NetworkAction {
    Deliver,
    Delay { until: Duration },
    Drop,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum Link {
    Connected,
    Partitioned,
}

impl From<Link> for LinkState {
    fn from(link: Link) -> Self {
        match link {
            Link::Connected => Self::Connected,
            Link::Partitioned => Self::Partitioned,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Action {
    Start(u32),
    Crash(u32),
    Rehost(u32),
    Time(Duration),
    Authority(u64),
    Link {
        from: u32,
        to: u32,
        state: Link,
    },
    ReceiptLoss {
        from: u32,
        to: u32,
    },
    Network {
        packet: PacketLabel,
        operation: NetworkAction,
    },
    Copy {
        original: PacketLabel,
        duplicate: PacketLabel,
    },
    Submit(Attempt),
    Admit(AttemptId),
    ObserveEffect(AttemptId),
    Publish(AttemptId),
    AcceptReply(AttemptId),
    Expire(AttemptId),
    Read(u32),
    Revoke(u32),
    Rotate(u32),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct ScheduledAction {
    pub(super) id: ActionId,
    pub(super) action: Action,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Scenario {
    pub(super) host_count: u32,
    pub(super) actions: Vec<ScheduledAction>,
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub(super) enum ScriptError {
    #[error("the topology needs between one and {HOST_LIMIT} hosts")]
    Hosts,
    #[error("the schedule exceeds {ACTION_LIMIT} actions")]
    Length,
    #[error("action {0:?} repeats or uses the horizon label range")]
    Label(ActionId),
    #[error("action {0:?} names a host outside the topology")]
    Host(ActionId),
    #[error("action {0:?} names a boot that no earlier start produced")]
    Boot(ActionId),
    #[error("action {0:?} names an attempt that no earlier submit authored")]
    Attempt(ActionId),
    #[error("action {0:?} names a packet label that no earlier send or copy authored")]
    Packet(ActionId),
    #[error("action {0:?} sets a virtual instant beyond the schedule limit")]
    Time(ActionId),
}

#[derive(Default)]
struct Authored {
    labels: BTreeSet<ActionId>,
    starts: BTreeSet<BootRef>,
    attempts: BTreeSet<AttemptId>,
    packets: BTreeSet<PacketLabel>,
}

impl Scenario {
    /// Validate references and resource bounds before any host runs.
    pub(super) fn validate(&self) -> Result<(), ScriptError> {
        if self.host_count == 0 || self.host_count > HOST_LIMIT {
            return Err(ScriptError::Hosts);
        }
        if self.actions.len() > ACTION_LIMIT {
            return Err(ScriptError::Length);
        }
        let mut authored = Authored::default();
        self.actions
            .iter()
            .try_for_each(|scheduled| authored.admit(self.host_count, scheduled))
    }

    pub(super) fn groups(&self) -> Vec<u32> {
        let groups: BTreeSet<u32> = self
            .actions
            .iter()
            .map(|action| action.id.group())
            .collect();
        groups.into_iter().collect()
    }

    pub(super) fn without_group(&self, group: u32) -> Self {
        Self {
            host_count: self.host_count,
            actions: self
                .actions
                .iter()
                .filter(|action| action.id.group() != group)
                .copied()
                .collect(),
        }
    }

    pub(super) fn position(&self, id: ActionId) -> usize {
        self.actions
            .iter()
            .position(|action| action.id == id)
            .unwrap_or(self.actions.len())
    }

    pub(super) fn attempts(&self) -> BTreeMap<AttemptId, Attempt> {
        self.actions
            .iter()
            .filter_map(|scheduled| match scheduled.action {
                Action::Submit(attempt) => Some((attempt.id, attempt)),
                _ => None,
            })
            .collect()
    }
}

impl Authored {
    fn admit(&mut self, hosts: u32, scheduled: &ScheduledAction) -> Result<(), ScriptError> {
        let id = scheduled.id;
        if !id.authored() || !self.labels.insert(id) {
            return Err(ScriptError::Label(id));
        }
        let host = |host: u32| {
            if host < hosts {
                Ok(())
            } else {
                Err(ScriptError::Host(id))
            }
        };
        match scheduled.action {
            Action::Start(index) => {
                host(index)?;
                self.starts.insert(BootRef {
                    host: index,
                    started_by: id,
                });
            }
            Action::Crash(index)
            | Action::Rehost(index)
            | Action::Read(index)
            | Action::Revoke(index)
            | Action::Rotate(index) => host(index)?,
            Action::Link { from, to, .. } | Action::ReceiptLoss { from, to } => {
                host(from)?;
                host(to)?;
            }
            Action::Time(now)
            | Action::Network {
                operation: NetworkAction::Delay { until: now },
                ..
            } if now > TIME_LIMIT => return Err(ScriptError::Time(id)),
            Action::Time(_) | Action::Authority(_) => {}
            Action::Network { packet, .. } => self.packet(id, packet)?,
            Action::Copy {
                original,
                duplicate,
            } => {
                self.packet(id, original)?;
                if duplicate.send != original.send
                    || duplicate.copy == 0
                    || !self.packets.insert(duplicate)
                {
                    return Err(ScriptError::Packet(id));
                }
            }
            Action::Submit(attempt) => self.submit(id, attempt)?,
            Action::Publish(attempt) => {
                self.attempt(id, attempt)?;
                self.packets.insert(PacketLabel { send: id, copy: 0 });
            }
            Action::Admit(attempt)
            | Action::ObserveEffect(attempt)
            | Action::AcceptReply(attempt)
            | Action::Expire(attempt) => self.attempt(id, attempt)?,
        }
        Ok(())
    }

    fn submit(&mut self, id: ActionId, attempt: Attempt) -> Result<(), ScriptError> {
        let boots = [attempt.from, attempt.route, attempt.target];
        if !boots.iter().all(|boot| self.starts.contains(boot)) {
            return Err(ScriptError::Boot(id));
        }
        if !self.attempts.insert(attempt.id) {
            return Err(ScriptError::Attempt(id));
        }
        self.packets.insert(PacketLabel { send: id, copy: 0 });
        Ok(())
    }

    fn attempt(&self, id: ActionId, attempt: AttemptId) -> Result<(), ScriptError> {
        if self.attempts.contains(&attempt) {
            Ok(())
        } else {
            Err(ScriptError::Attempt(id))
        }
    }

    fn packet(&self, id: ActionId, packet: PacketLabel) -> Result<(), ScriptError> {
        if self.packets.contains(&packet) {
            Ok(())
        } else {
            Err(ScriptError::Packet(id))
        }
    }
}
