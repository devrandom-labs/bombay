use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use behavior::User;
use communication::TrySendError;
use timers::TimerQueue;

use crate::MailAddr;
use crate::domain::auth::ReplayWindow;
use crate::local::identity::Identity;
use crate::ports::identity::{
    ActorHost, AuthorityTime, AuthorizationRefusal, DeploymentMode, PrincipalAid, ProofPurpose,
    ProofSubject, ProtectionInput, RequestBinding, VerificationContext, VerificationFailure,
    VerificationInput, VerifiedEvidence,
};
#[cfg(feature = "conformance")]
use crate::ports::identity::{AuthorizationDenial, CallerSession};
use crate::ports::transport::{Datagram, Endpoint, Handoff, TransportPort};
use crate::testing::sim::{HostInput, HostStep, LinkError, SimHost};

use super::actor::{AttemptId, Effect, Expiry, Native, Notice, Ticket};
use super::identity::{Directory, Policy, ProofError, Provider, deployment};

pub(super) const REQUEST: u8 = 1;
pub(super) const REPLY: u8 = 2;
const REPLAY_CAPACITY: NonZeroUsize = NonZeroUsize::new(8).expect("eight fixture callers");
pub(super) const INBOX_CAPACITY: usize = 8;
const LEASE: u8 = 0;

pub(super) struct Attempt {
    pub(super) id: AttemptId,
    pub(super) route: Endpoint,
    pub(super) binding: RequestBinding,
}

pub(super) enum Local {
    Rehost,
    Submit(Box<Attempt>),
    Forward {
        attempt: AttemptId,
        to: Endpoint,
        datagram: Datagram,
    },
    Admit(AttemptId),
    ObserveEffect,
    Publish(AttemptId),
    AcceptReply(AttemptId),
    Expire(AttemptId),
    Read,
    Hold,
    Revoke(PrincipalAid),
    Rotate(PrincipalAid),
    Schedule {
        id: u8,
        at: Duration,
    },
}

#[derive(Debug)]
pub(super) enum Observation {
    Hosted {
        actor: ActorHost,
        booted_at: Duration,
    },
    Staged {
        from: Endpoint,
    },
    InboxFull {
        from: Endpoint,
        datagram: Datagram,
    },
    Submission {
        attempt: AttemptId,
        purpose: ProofPurpose,
        handoff: Handoff<LinkError>,
    },
    ProtectionRefused {
        attempt: AttemptId,
        purpose: ProofPurpose,
        cause: ProofError,
    },
    Verified {
        attempt: AttemptId,
        purpose: ProofPurpose,
        binding: Box<RequestBinding>,
    },
    VerificationRefused {
        attempt: AttemptId,
        cause: VerificationFailure<ProofError>,
    },
    Admission {
        attempt: AttemptId,
        admission: Admission,
    },
    Effect(User<MailAddr, Effect>),
    Ledger(User<MailAddr, Vec<Effect>>),
    #[cfg(feature = "conformance")]
    PublicationRefused {
        attempt: AttemptId,
        cause: PublicationRefusal,
    },
    Outcome {
        attempt: AttemptId,
        outcome: Outcome,
    },
    Held(Held),
    Revoked(PrincipalAid),
    Rotated(PrincipalAid),
    TimerExpired(User<MailAddr, Expiry>),
    Inapplicable(Precondition),
}

/// The live host could not apply the selected local input.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Precondition {
    NotOutstanding(AttemptId),
    NoReply(AttemptId),
    NoPublication(AttemptId),
    NoEffect,
    EffectPending,
}

#[derive(Debug)]
pub(super) enum Admission {
    NotStaged,
    Target,
    Refused(AuthorizationRefusal),
    Reserved,
    Mailbox(Result<(), TrySendError<Effect>>),
}

#[cfg(feature = "conformance")]
#[derive(Debug)]
pub(super) enum PublicationRefusal {
    Authority(AuthorizationRefusal),
    MissingRoute(CallerSession),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Outcome {
    Uncertain,
    Completed,
    #[cfg(feature = "conformance")]
    Denied(AuthorizationDenial),
    Refused(LinkError),
    Authorization(AuthorizationRefusal),
    Payload,
}

pub(super) struct Held(pub(super) Ticket);

impl fmt::Debug for Held {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Held").finish_non_exhaustive()
    }
}

pub(super) enum Defect {
    None,
    Ledger(Rc<RefCell<Vec<Effect>>>),
    Replay(Rc<RefCell<ReplayWindow>>),
    DoubleEffect,
}

impl Defect {
    pub(super) fn retain_replay() -> Self {
        Self::Replay(Rc::new(RefCell::new(ReplayWindow::new(REPLAY_CAPACITY))))
    }
}

pub(super) struct Config {
    pub(super) directory: Directory,
    pub(super) defect: Defect,
    pub(super) lease: Option<Duration>,
}

enum Publication {
    Reply(Response),
    #[cfg(feature = "conformance")]
    Denial(VerifiedEvidence),
}

struct Response {
    to: Endpoint,
    evidence: VerifiedEvidence,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Effects {
    Once,
    Twice,
}

enum Replay {
    Volatile(ReplayWindow),
    Retained(Rc<RefCell<ReplayWindow>>),
}

pub(super) struct Host {
    native: Native,
    endpoint: Endpoint,
    actor: ActorHost,
    booted_at: Duration,
    now: Rc<Cell<AuthorityTime>>,
    directory: Directory,
    identity: Identity<Provider, Policy>,
    replay: Replay,
    retained_ledger: Option<Rc<RefCell<Vec<Effect>>>>,
    effects: Effects,
    timers: TimerQueue<Duration, u8, u8>,
    inbox: VecDeque<Datagram>,
    outstanding: BTreeMap<AttemptId, RequestBinding>,
    admitted: BTreeMap<AttemptId, Response>,
    unobserved: usize,
    publications: BTreeMap<AttemptId, Publication>,
}

impl SimHost for Host {
    type Config = Config;
    type Input = Local;
    type Observation = Observation;
    type StartupError = io::Error;

    fn boot(config: &Config, endpoint: &Endpoint, now: Duration) -> Result<Self, io::Error> {
        let retained_ledger = match &config.defect {
            Defect::Ledger(ledger) => Some(Rc::clone(ledger)),
            Defect::None | Defect::Replay(_) | Defect::DoubleEffect => None,
        };
        let native = Native::start(
            retained_ledger
                .as_ref()
                .map_or_else(Vec::new, |ledger| ledger.borrow().clone()),
        )?;
        let actor = ActorHost {
            node: endpoint.node().clone(),
            runtime: endpoint.session().clone(),
            generation: native.root.0,
        };
        let authority = Rc::new(Cell::new(AuthorityTime(0)));
        let directory = config.directory.clone();
        let identity = Identity::new(
            DeploymentMode::ExplicitTest,
            deployment(),
            Provider::new(endpoint.clone(), directory.clone()),
            Policy::new(directory.clone(), authority.clone()),
        )
        .expect("explicit simulator assurance");
        let replay = match &config.defect {
            Defect::Replay(shared) => Replay::Retained(Rc::clone(shared)),
            Defect::None | Defect::Ledger(_) | Defect::DoubleEffect => {
                Replay::Volatile(ReplayWindow::new(REPLAY_CAPACITY))
            }
        };
        let mut timers = TimerQueue::new();
        if let Some(lease) = config.lease {
            let at = now
                .checked_add(lease)
                .expect("finite virtual lease deadline");
            let _token = timers
                .schedule(LEASE, at, LEASE)
                .expect("finite virtual timer schedule");
        }
        Ok(Self {
            native,
            endpoint: endpoint.clone(),
            actor,
            booted_at: now,
            now: authority,
            directory,
            identity,
            replay,
            retained_ledger,
            effects: match config.defect {
                Defect::DoubleEffect => Effects::Twice,
                Defect::None | Defect::Ledger(_) | Defect::Replay(_) => Effects::Once,
            },
            timers,
            inbox: VecDeque::new(),
            outstanding: BTreeMap::new(),
            admitted: BTreeMap::new(),
            unobserved: 0,
            publications: BTreeMap::new(),
        })
    }

    fn advance(&mut self, input: HostInput<Local>, step: &mut HostStep<'_, Observation>) {
        self.now.set(step.authority());
        match input {
            HostInput::Packet { from, datagram } => {
                if self.inbox.len() == INBOX_CAPACITY {
                    step.observe(Observation::InboxFull { from, datagram });
                    return;
                }
                self.inbox.push_back(datagram);
                step.observe(Observation::Staged { from });
            }
            HostInput::Local(input) => self.local(input, step),
            HostInput::Tick(now) => {
                while let Some(expired) = self.timers.pop_due(now) {
                    step.observe(Observation::TimerExpired(self.native.expire(expired)));
                }
            }
        }
    }
}

impl Host {
    fn local(&mut self, input: Local, step: &mut HostStep<'_, Observation>) {
        match input {
            Local::Rehost => {
                self.directory
                    .borrow_mut()
                    .rehost(&self.actor, &self.endpoint);
                step.observe(Observation::Hosted {
                    actor: self.actor.clone(),
                    booted_at: self.booted_at,
                });
            }
            Local::Submit(attempt) => self.submit(*attempt, step),
            Local::Forward {
                attempt,
                to,
                datagram,
            } => {
                let handoff = step.try_send(&to, datagram);
                step.observe(Observation::Submission {
                    attempt,
                    purpose: ProofPurpose::Request,
                    handoff,
                });
            }
            Local::Admit(attempt) => self.admit(attempt, step),
            Local::ObserveEffect => self.observe_effect(step),
            Local::Publish(attempt) => self.publish(attempt, step),
            Local::AcceptReply(attempt) => self.accept_reply(attempt, step),
            Local::Expire(attempt) => {
                let observation = match self.outstanding.remove(&attempt) {
                    Some(_) => Observation::Outcome {
                        attempt,
                        outcome: Outcome::Uncertain,
                    },
                    None => Observation::Inapplicable(Precondition::NotOutstanding(attempt)),
                };
                step.observe(observation);
            }
            Local::Read if self.unobserved > 0 => {
                step.observe(Observation::Inapplicable(Precondition::EffectPending));
            }
            Local::Read => {
                let User {
                    from,
                    message: Notice::Ledger(ledger),
                } = self.native.read()
                else {
                    panic!("selected native read must return a ledger");
                };
                step.observe(Observation::Ledger(User::new(from, ledger)));
            }
            Local::Hold => step.observe(Observation::Held(Held(self.native.hold()))),
            Local::Revoke(principal) => {
                self.directory.borrow_mut().revoke(principal.clone());
                step.observe(Observation::Revoked(principal));
            }
            Local::Rotate(principal) => {
                self.directory.borrow_mut().rotate(principal.clone());
                step.observe(Observation::Rotated(principal));
            }
            Local::Schedule { id, at } => {
                let _token = self
                    .timers
                    .schedule(id, at, id)
                    .expect("finite virtual timer schedule");
            }
        }
    }

    fn submit(&mut self, attempt: Attempt, step: &mut HostStep<'_, Observation>) {
        let Attempt { id, route, binding } = attempt;
        let purpose = ProofPurpose::Request;
        let protected = Arc::from([REQUEST, id.0]);
        let datagram = match self.protect(protected, proof(&binding, purpose)) {
            Ok(datagram) => datagram,
            Err(cause) => {
                step.observe(Observation::ProtectionRefused {
                    attempt: id,
                    purpose,
                    cause,
                });
                return;
            }
        };
        let handoff = step.try_send(&route, datagram);
        let refusal = match &handoff {
            Handoff::Refused { cause, .. } => Some(*cause),
            Handoff::Uncertain { .. } | Handoff::Enqueued => {
                self.outstanding.insert(id, binding);
                None
            }
        };
        step.observe(Observation::Submission {
            attempt: id,
            purpose,
            handoff,
        });
        if let Some(cause) = refusal {
            step.observe(Observation::Outcome {
                attempt: id,
                outcome: Outcome::Refused(cause),
            });
        }
    }

    fn admit(&mut self, attempt: AttemptId, step: &mut HostStep<'_, Observation>) {
        let Some(datagram) = self
            .inbox
            .iter()
            .position(|datagram| datagram.protected() == [REQUEST, attempt.0])
            .and_then(|index| self.inbox.remove(index))
        else {
            admission(step, attempt, Admission::NotStaged);
            return;
        };
        let deployment = deployment();
        let context = VerificationContext::InboundRequest {
            deployment: &deployment,
        };
        let Some(evidence) = self.verify(attempt, &datagram, context, step) else {
            return;
        };
        let binding = evidence
            .request_binding()
            .expect("verified sim evidence carries request binding");
        if binding.target != self.actor {
            admission(step, attempt, Admission::Target);
            return;
        }
        let expected = proof(binding, ProofPurpose::Request);
        let guard = match self.identity.authorize(&evidence, expected) {
            Ok(guard) => guard,
            Err(cause) => {
                admission(step, attempt, Admission::Refused(cause));
                #[cfg(feature = "conformance")]
                self.publications
                    .insert(attempt, Publication::Denial(evidence));
                return;
            }
        };
        let to = self
            .directory
            .borrow()
            .reply_to(&binding.caller)
            .expect("the current authorization loan recognizes this caller")
            .clone();
        let reservation = match &mut self.replay {
            Replay::Volatile(window) => window.reserve(&binding.caller, binding.sequence),
            Replay::Retained(window) => window
                .borrow_mut()
                .reserve(&binding.caller, binding.sequence),
        };
        if let Err(cause) = reservation {
            admission(
                step,
                attempt,
                Admission::Refused(AuthorizationRefusal::Replay(cause)),
            );
            return;
        }
        admission(step, attempt, Admission::Reserved);
        let mailbox = self.native.admit(Effect {
            attempt,
            caller: binding.caller.clone(),
            sequence: binding.sequence,
        });
        if mailbox.is_ok() {
            self.unobserved = self.unobserved.checked_add(1).expect("bounded mailbox");
            if self.effects == Effects::Twice
                && self
                    .native
                    .admit(Effect {
                        attempt,
                        caller: binding.caller.clone(),
                        sequence: binding.sequence,
                    })
                    .is_ok()
            {
                self.unobserved = self.unobserved.checked_add(1).expect("bounded mailbox");
            }
        }
        drop(guard);
        if mailbox.is_ok() {
            self.admitted.insert(attempt, Response { to, evidence });
        }
        admission(step, attempt, Admission::Mailbox(mailbox));
    }

    fn observe_effect(&mut self, step: &mut HostStep<'_, Observation>) {
        let Some(unobserved) = self.unobserved.checked_sub(1) else {
            step.observe(Observation::Inapplicable(Precondition::NoEffect));
            return;
        };
        self.unobserved = unobserved;
        let User {
            from,
            message: Notice::Incremented(effect),
        } = self.native.observe()
        else {
            panic!("selected native turn must return an increment");
        };
        match self.admitted.remove(&effect.attempt) {
            Some(request) => {
                self.publications
                    .insert(effect.attempt, Publication::Reply(request));
            }
            // The injected defect's second effect has no admitted request of its own.
            None if self.effects == Effects::Twice => {}
            None => panic!("effect belongs to an admitted request"),
        }
        if let Some(ledger) = self.retained_ledger.as_ref() {
            ledger.borrow_mut().push(effect.clone());
        }
        step.observe(Observation::Effect(User::new(from, effect)));
    }

    fn publish(&mut self, attempt: AttemptId, step: &mut HostStep<'_, Observation>) {
        let Some(publication) = self.publications.remove(&attempt) else {
            step.observe(Observation::Inapplicable(Precondition::NoPublication(
                attempt,
            )));
            return;
        };
        let (response, purpose, protected) = match publication {
            Publication::Reply(response) => {
                (response, ProofPurpose::Reply, Arc::from([REPLY, attempt.0]))
            }
            #[cfg(feature = "conformance")]
            Publication::Denial(evidence) => {
                let caller = &evidence
                    .request_binding()
                    .expect("verified denial request carries request binding")
                    .caller;
                let to = self.directory.borrow().reply_to(caller).cloned();
                let Some(to) = to else {
                    step.observe(Observation::PublicationRefused {
                        attempt,
                        cause: PublicationRefusal::MissingRoute(caller.clone()),
                    });
                    return;
                };
                (
                    Response { to, evidence },
                    ProofPurpose::Denial,
                    Arc::from(AuthorizationDenial::Forbidden.protected_bytes()),
                )
            }
        };
        let Response { to, evidence } = response;
        let binding = evidence
            .request_binding()
            .expect("verified sim evidence carries request binding");
        let datagram = match self.protect(protected, proof(binding, purpose)) {
            Ok(datagram) => datagram,
            Err(cause) => {
                step.observe(Observation::ProtectionRefused {
                    attempt,
                    purpose,
                    cause,
                });
                return;
            }
        };
        #[cfg(feature = "conformance")]
        let denial = if purpose == ProofPurpose::Denial {
            match self
                .identity
                .authorize_denial_publication(&evidence, binding)
            {
                Ok(guard) => Some(guard),
                Err(cause) => {
                    step.observe(Observation::PublicationRefused {
                        attempt,
                        cause: PublicationRefusal::Authority(cause),
                    });
                    return;
                }
            }
        } else {
            None
        };
        let handoff = step.try_send(&to, datagram);
        #[cfg(feature = "conformance")]
        drop(denial);
        step.observe(Observation::Submission {
            attempt,
            purpose,
            handoff,
        });
    }

    fn accept_reply(&mut self, attempt: AttemptId, step: &mut HostStep<'_, Observation>) {
        let Some(binding) = self.outstanding.get(&attempt) else {
            step.observe(Observation::Inapplicable(Precondition::NotOutstanding(
                attempt,
            )));
            return;
        };
        let Some(datagram) = self
            .inbox
            .iter()
            .position(|datagram| !matches!(datagram.protected(), [REQUEST, _]))
            .and_then(|index| self.inbox.remove(index))
        else {
            step.observe(Observation::Inapplicable(Precondition::NoReply(attempt)));
            return;
        };
        let purpose = match datagram.protected() {
            [REPLY, _] => ProofPurpose::Reply,
            _ => ProofPurpose::Denial,
        };
        let expected = proof(binding, purpose);
        let Some(evidence) = self.verify(
            attempt,
            &datagram,
            VerificationContext::Expected(expected),
            step,
        ) else {
            return;
        };
        let outcome = self.reply_outcome(attempt, expected, &evidence, &datagram);
        match outcome {
            Outcome::Completed => {
                self.outstanding.remove(&attempt);
            }
            #[cfg(feature = "conformance")]
            Outcome::Denied(_) => {
                self.outstanding.remove(&attempt);
            }
            _ => {}
        }
        step.observe(Observation::Outcome { attempt, outcome });
    }

    fn reply_outcome(
        &self,
        attempt: AttemptId,
        expected: ProofSubject<'_>,
        evidence: &VerifiedEvidence,
        datagram: &Datagram,
    ) -> Outcome {
        match expected {
            ProofSubject::Reply(_) if datagram.protected() == [REPLY, attempt.0] => {
                match self.identity.authorize(evidence, expected) {
                    Ok(_guard) => Outcome::Completed,
                    Err(cause) => Outcome::Authorization(cause),
                }
            }
            #[cfg(feature = "conformance")]
            ProofSubject::Denial(request)
                if datagram.protected() == AuthorizationDenial::Forbidden.protected_bytes() =>
            {
                match self.identity.authorize_received_denial(evidence, request) {
                    Ok(_guard) => Outcome::Denied(AuthorizationDenial::Forbidden),
                    Err(cause) => Outcome::Authorization(cause),
                }
            }
            _ => Outcome::Payload,
        }
    }

    fn protect(&self, bytes: Arc<[u8]>, subject: ProofSubject<'_>) -> Result<Datagram, ProofError> {
        let proof = prepared(self.identity.protect(ProtectionInput {
            protected: &bytes,
            subject,
        }))?;
        Ok(Datagram::new(bytes, Arc::from(proof)))
    }

    fn verify(
        &self,
        attempt: AttemptId,
        datagram: &Datagram,
        context: VerificationContext<'_>,
        step: &mut HostStep<'_, Observation>,
    ) -> Option<VerifiedEvidence> {
        let input = VerificationInput {
            protected: datagram.protected(),
            proof: datagram.proof(),
            context,
        };
        match prepared(self.identity.verify(input)) {
            Ok(evidence) => {
                let binding = evidence
                    .request_binding()
                    .expect("verified sim evidence carries request binding");
                step.observe(Observation::Verified {
                    attempt,
                    purpose: evidence.purpose(),
                    binding: Box::new(binding.clone()),
                });
                Some(evidence)
            }
            Err(cause) => {
                step.observe(Observation::VerificationRefused { attempt, cause });
                None
            }
        }
    }
}

fn proof(binding: &RequestBinding, purpose: ProofPurpose) -> ProofSubject<'_> {
    match purpose {
        ProofPurpose::Request => ProofSubject::Request(binding),
        ProofPurpose::Forward => ProofSubject::Forward(binding),
        ProofPurpose::Reply => ProofSubject::Reply(binding),
        ProofPurpose::Denial => ProofSubject::Denial(binding),
        ProofPurpose::NodeAdvertisement
        | ProofPurpose::AdvertisementWithdrawal
        | ProofPurpose::TopicPublication => {
            panic!("sim host proof helper expects request-scoped purpose")
        }
    }
}

fn admission(step: &mut HostStep<'_, Observation>, attempt: AttemptId, admission: Admission) {
    step.observe(Observation::Admission { attempt, admission });
}

fn prepared<Value>(future: impl Future<Output = Value>) -> Value {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("fixture proofs never wait on the actor runtime"),
    }
}
