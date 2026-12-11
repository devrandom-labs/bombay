use bombay::behavior::{
    ActiveTurn, Behavior, BehaviorActed, BehaviorBase, Never, NoBirths, Protocol, User,
};
use bombay::{composition::StashRoute, prelude::*};

struct Root;

impl Protocol for Root {
    type Addr = MailAddr;
    type Msg = Never;
}

impl BehaviorBase for Root {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Root {
    type Protocol = Self;
    type Event = User<MailAddr, Never>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {}
    }
}

const fn route(_: &Root, message: &Never) -> StashRoute {
    match *message {}
}

fn main() {
    let root = bombay::composition::UnlimitedStash::new(Root, route).stop_on_shutdown();
    let _application = App::new().actor(root);
}
