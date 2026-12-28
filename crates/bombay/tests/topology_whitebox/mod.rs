//! Whitebox tests of the actor topology.

use super::*;
use behavior::User;
use communication::{Config, Mailbox, mailbox_channel};
use std::sync::{Barrier, mpsc};
use std::thread;
use std::time::Duration;

use crate::address::MailAddr;
use crate::local::endpoint::ActorRef;
use crate::local::ingress::Admission;
use crate::observe;

struct RootProtocol;

impl Protocol for RootProtocol {
    type Addr = MailAddr;
    type Msg = ();
}

#[test]
fn shared_host_retains_the_owned_registration_scope() {
    let owned_space = Arc::new(ActorSpace::<RootProtocol>::new());
    let shared_space = Arc::clone(&owned_space);
    let owned_scope = owned_space.registration_scope_id();

    assert_eq!(
        Hosts::<RootProtocol>::space(&owned_space).registration_scope_id(),
        owned_scope
    );
    assert_eq!(
        Hosts::<RootProtocol>::space(&shared_space).registration_scope_id(),
        owned_scope
    );
}

#[test]
fn hosted_space_retains_the_owned_registration_scope() {
    let owned_space = ActorSpace::<RootProtocol>::new();
    let owned_scope = owned_space.registration_scope_id();
    let hosted_space = owned_space;

    assert_eq!(
        Hosts::<RootProtocol>::space(&hosted_space).registration_scope_id(),
        owned_scope
    );
}

#[test]
fn logical_host_resolves_an_exact_claimed_endpoint() {
    let address = MailAddr(41);
    let Mailbox {
        control,
        owner: mailbox_owner,
        actor_ref: mailbox,
        consumer: receiver,
    } = mailbox_channel::<User<MailAddr, ()>, User<MailAddr, ()>>(Config::new(1));
    let admission = Arc::new(Admission::new(mailbox_owner));
    let (publisher, observation) = observe::pair();
    let actor = ActorRef::<RootProtocol>::external(
        address,
        mailbox,
        Arc::downgrade(&admission),
        observation,
    );
    let owned_space = ActorSpace::<RootProtocol>::new();
    let claim = owned_space
        .try_claim(address, actor)
        .expect("the address is vacant");
    let hosted_space = owned_space;

    let resolved = hosted_space
        .space()
        .resolve(&address)
        .map(|actor| actor.as_ref().clone())
        .expect("the live claim is resolvable");
    assert_eq!(resolved.address(), address);
    assert!(hosted_space.space().resolve(&MailAddr(42)).is_none());
    drop((claim, control, publisher, admission, receiver));
}

struct OtherProtocol;

impl Protocol for OtherProtocol {
    type Addr = MailAddr;
    type Msg = u8;
}

#[test]
fn application_spaces_allocate_one_shared_namespace_per_protocol() {
    let spaces = AppSpaces::default();
    let first = spaces.of::<RootProtocol>().registration_scope_id();

    assert_eq!(spaces.of::<RootProtocol>().registration_scope_id(), first);
    assert_eq!(
        Hosts::<RootProtocol>::space(&spaces).registration_scope_id(),
        first
    );
    assert_ne!(spaces.of::<OtherProtocol>().registration_scope_id(), first);
}

#[test]
fn concurrent_first_use_allocates_exactly_one_namespace() {
    const THREADS: usize = 8;
    let spaces = Arc::new(AppSpaces::default());
    let start = Arc::new(Barrier::new(THREADS));
    let scopes = (0..THREADS)
        .map(|_| {
            let spaces = Arc::clone(&spaces);
            let start = Arc::clone(&start);
            thread::spawn(move || {
                start.wait();
                spaces.of::<RootProtocol>().registration_scope_id()
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|racer| racer.join().expect("the racing lookup returns its scope"))
        .collect::<Vec<_>>();

    let settled = spaces.of::<RootProtocol>().registration_scope_id();
    assert_eq!(scopes, vec![settled; THREADS]);
}

type RootThenOther = BirthProtocol<RootProtocol, BirthProtocol<OtherProtocol, NoBirthProtocols>>;

#[test]
fn resolved_targets_are_found_without_another_registry_lookup() {
    let registry = AppSpaces::default();
    let targets = RootThenOther::resolve(&registry);
    let root = registry.of::<RootProtocol>().registration_scope_id();
    let other = registry.of::<OtherProtocol>().registration_scope_id();
    let (finished, found) = mpsc::sync_channel(1);
    let locked = registry.write_lock_for_test();

    // A lookup in the registry would wait for the guard above, so these run on
    // their own thread and the test bounds how long it waits.
    let finder = thread::spawn(move || {
        let scopes = (
            targets
                .find::<RootProtocol>()
                .map(ActorSpace::registration_scope_id),
            targets
                .find::<OtherProtocol>()
                .map(ActorSpace::registration_scope_id),
        );
        finished
            .send(scopes)
            .expect("the test still waits for the lookups");
    });
    let found = found.recv_timeout(Duration::from_secs(30));
    drop(locked);

    finder.join().expect("every lookup ended");
    assert_eq!(found, Ok((Some(root), Some(other))));
}

#[test]
fn duplicate_target_protocol_resolves_to_one_space() {
    type Twice = BirthProtocol<RootProtocol, BirthProtocol<RootProtocol, NoBirthProtocols>>;
    let registry = AppSpaces::default();
    let targets = Twice::resolve(&registry);

    assert_eq!(
        targets.space.registration_scope_id(),
        targets.later.space.registration_scope_id()
    );
    assert_eq!(
        targets
            .find::<RootProtocol>()
            .map(ActorSpace::registration_scope_id),
        Some(registry.of::<RootProtocol>().registration_scope_id())
    );
}

#[test]
fn an_undeclared_target_is_absent_from_the_resolved_spaces() {
    type RootOnly = BirthProtocol<RootProtocol, NoBirthProtocols>;
    let targets = RootOnly::resolve(&AppSpaces::default());

    assert!(targets.find::<OtherProtocol>().is_none());
}
