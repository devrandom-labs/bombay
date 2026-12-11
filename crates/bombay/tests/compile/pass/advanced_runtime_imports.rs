use bombay::prelude::{MailAddr, Protocol};
use bombay::{ActorSpace, Hosts};

struct Orders;

impl Protocol for Orders {
    type Addr = MailAddr;
    type Msg = ();
}

fn require_host<T: Hosts<Orders>>(_: &T) {}

fn main() {
    require_host(&ActorSpace::<Orders>::new());
}
