use bombay::ActorSpace;
use bombay::actors::ActorExt;
use bombay::behavior::{Behavior, Never};
use bombay::entity::{EntityDefinition, EntityId};
use bombay::prelude::{Hosted, StopOnShutdown};

use super::account::Account;

type AccountProtocol = <StopOnShutdown<Account> as Behavior>::Protocol;

// Only hydration is policy; the observer hooks keep their default discard.
pub(super) struct Accounts;

impl EntityDefinition for Accounts {
    type Id = u64;
    type Behavior = StopOnShutdown<Account>;
    type Hosts = Hosted<ActorSpace<AccountProtocol>>;
    type HydrationError = Never;
    type Terminal = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "hydration work begins when the native port polls its future"
    )]
    async fn hydrate(&self, _: EntityId<u64>) -> Result<Self::Behavior, Never> {
        Ok(Account { balance: 0 }.stop_on_shutdown())
    }
}
