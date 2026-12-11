struct Documents(Vec<Box<[u8]>>);

#[bombay::actor]
impl Documents {
    fn receive(&mut self, document: Box<[u8]>) -> bombay::behavior::BehaviorActed<Self> {
        self.0.push(document);
        Ok(bombay::behavior::Actions::cont())
    }
}

struct Clock;

#[bombay::actor(message = bombay::behavior::Never)]
impl Clock {}

fn same_actor<Actor>(_: &Actor, _: &Actor) {}

async fn compose(app: &mut bombay::RunningApp) {
    let refused = app
        .external::<bombay::behavior::MessageProtocol<
            bombay::MailAddr,
            bombay::behavior::User<bombay::MailAddr, Box<[u8]>>,
        >>()
        .expect("the exact refusal recipient exists");
    let root = bombay::actors::ActorExt::with_stash(
        Documents(Vec::new()),
        2,
        refused.recipient(),
        |_, _| bombay::composition::StashRoute::Stash,
    );
    let direct =
        bombay::composition::Stash::new(Documents(Vec::new()), 2, refused.recipient(), |_, _| {
            bombay::composition::StashRoute::Stash
        });
    same_actor(&root, &direct);
    let root = bombay::actors::ActorExt::stop_on_shutdown(root);
    let _documents = app.launch(root).await;

    // No user input can enter this advanced composition. It needs no refusal
    // recipient, cloned message or structural alias.
    let clock = bombay::composition::UnlimitedStash::new(Clock, |_, message| match *message {});
    let clock =
        bombay::actors::ActorExt::with_one_shot(clock, core::time::Duration::from_secs(1), |_| {
            bombay::behavior::Actions::stop()
        });
    let clock = bombay::actors::ActorExt::stop_on_shutdown(clock);
    let _clock = app.launch(clock).await;
}

fn main() {
    let _ = compose;
}
