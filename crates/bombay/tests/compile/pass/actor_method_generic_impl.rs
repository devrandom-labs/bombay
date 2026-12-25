use bombay::prelude::*;

#[derive(Clone)]
struct Counter<Step, const SCALE: u64 = 1> {
    value: Step,
}

#[bombay::actor]
impl<Step, const SCALE: u64> Counter<Step, SCALE>
where
    Step: Copy + Into<u64> + Send + Sync + 'static,
{
    fn value(&self) -> u64 {
        self.value.into() * SCALE
    }

    fn replace(&mut self, value: Step) -> Step {
        core::mem::replace(&mut self.value, value)
    }

    async fn scaled(&self, factor: u64) -> u64 {
        self.value.into() * SCALE * factor
    }
}

async fn calls(counter: ActorRef<Counter<u8, 2>>) -> Result<u64, LocalCallError> {
    let previous: u8 = counter.replace(3).await?;
    Ok(u64::from(previous) + counter.value().await? + counter.scaled(5).await?)
}

/// The names every generated item once used, as the actor's own parameters.
struct Dialer<Client, Call> {
    client: Client,
    last: Call,
}

#[bombay::actor]
impl<Client, Call> Dialer<Client, Call>
where
    Client: Copy + Send + 'static,
    Call: Copy + Send + 'static,
{
    fn dial(&mut self, call: Call) -> Client {
        self.last = call;
        self.client
    }

    fn last(&self) -> Call {
        self.last
    }

    fn hang_up(&mut self) {}
}

async fn dials(dialer: ActorRef<Dialer<u8, char>>) -> Result<(u8, char), LocalCallError> {
    dialer.hang_up().await?;
    Ok((dialer.dial('a').await?, dialer.last().await?))
}

#[cfg(feature = "remote")]
mod remote {
    use std::sync::Arc;

    use bombay::prelude::*;
    use bombay::remote::RemoteFanOutRef;

    pub trait Names: Send + Sync + 'static {
        fn count(&self) -> u64;
    }

    /// A peer names this protocol by an unsized backend it never holds.
    pub struct SharedDir<S: ?Sized> {
        names: Arc<S>,
    }

    #[bombay::actor(remote)]
    impl<S: ?Sized + Names> SharedDir<S> {
        pub fn count(&self) -> u64 {
            self.names.count()
        }
    }

    pub struct SharedPair<Left: ?Sized, Right: ?Sized> {
        left: Arc<Left>,
        right: Arc<Right>,
    }

    #[bombay::actor(remote)]
    impl<Left, Right> SharedPair<Left, Right>
    where
        Left: Names + ?Sized,
        Right: Names + ?Sized,
    {
        pub fn differ(&self) -> bool {
            self.left.count() != self.right.count()
        }
    }

    pub mod mod_api {
        #[derive(serde::Deserialize, serde::Serialize)]
        pub struct State(pub u64);
    }

    pub struct Engine<State> {
        state: State,
    }

    /// `mod_api::State` is a concrete wire type, not the parameter `State`.
    #[bombay::actor(remote)]
    impl<State: Copy + Into<u64> + Send + 'static> Engine<State> {
        pub fn advance(&mut self, by: mod_api::State) -> mod_api::State {
            mod_api::State(self.state.into() + by.0)
        }
    }

    pub struct Directory<B = ()> {
        backend: B,
    }

    #[bombay::actor(remote)]
    impl<B: Names> Directory<B> {
        pub fn count(&self) -> u64 {
            self.backend.count()
        }
    }

    /// The parameter names a key-routed remote expansion once used itself.
    pub struct Routed<RemoteClient, Target> {
        client: RemoteClient,
        target: Target,
    }

    #[bombay::actor(remote)]
    impl<RemoteClient, Target> Routed<RemoteClient, Target>
    where
        RemoteClient: Names + Clone,
        Target: Names + Clone,
    {
        pub fn count(&self, #[bombay(route_key)] _account: String) -> u64 {
            self.client.count().max(self.target.count())
        }
    }

    /// Caller-only references need no backend bound.
    pub async fn reads<Id: MeshIdentity>(
        shared: RemoteRef<SharedDir<dyn Names>, Id>,
        fan_out: RemoteFanOutRef<SharedDir<dyn Names>, Id>,
        engine: RemoteRef<Engine<()>, Id>,
        directory: RemoteRef<Directory, Id>,
    ) -> Result<u64, RemoteCallError<Id::Error>> {
        let _refused = fan_out.count().await;
        let advanced = engine.advance(mod_api::State(1)).await?;
        Ok(shared.count().await? + advanced.0 + directory.count().await?)
    }

    pub fn exposes<A: RemoteActor>(actor: A) -> impl Sized {
        actor.expose()
    }

    pub fn hosts<B: Names + Clone>(
        names: Arc<dyn Names>,
        backend: B,
    ) -> (impl Sized, impl Sized, impl Sized, impl Sized, impl Sized) {
        (
            exposes(SharedDir {
                names: Arc::clone(&names),
            }),
            exposes(SharedPair {
                left: Arc::clone(&names),
                right: names,
            }),
            exposes(Engine { state: 1_u8 }),
            exposes(Directory {
                backend: backend.clone(),
            }),
            exposes(Routed {
                client: backend.clone(),
                target: backend,
            }),
        )
    }
}

fn main() {
    let _unused = calls;
    let _unused = dials;
}
