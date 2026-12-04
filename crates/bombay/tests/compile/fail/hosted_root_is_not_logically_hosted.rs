use bombay::behavior::Behavior;
use bombay::{Hosted, HostedRoot, Hosts};

fn require_host<T: Hosts<<HostedRoot as Behavior>::Protocol>>() {}

fn main() {
    require_host::<Hosted<()>>();
}
