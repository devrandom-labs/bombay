#[derive(Default)]
struct ShadowVia;

#[bombay::actor(remote)]
impl ShadowVia {
    fn via(&self) {}
}

#[derive(Default)]
struct ShadowRawVia;

#[bombay::actor(remote)]
impl ShadowRawVia {
    fn r#via(&self) {}
}

#[derive(Default)]
struct ShadowRawTimeout;

#[bombay::actor(remote)]
impl ShadowRawTimeout {
    fn r#with_timeout(&self) {}
}

#[derive(Default)]
struct UnknownPermission;

#[bombay::actor(remote)]
impl UnknownPermission {
    #[bombay(permission = "delete")]
    fn drop_all(&mut self) {}
}

#[derive(Default)]
struct UnknownKey;

#[bombay::actor(remote)]
impl UnknownKey {
    #[bombay(role = "admin")]
    fn configure(&mut self) {}
}

#[derive(Default)]
struct DuplicatePermission;

#[bombay::actor(remote)]
impl DuplicatePermission {
    #[bombay(permission = "send")]
    #[bombay(permission = "stop")]
    fn halt(&mut self) {}
}

#[derive(Default)]
struct LocalOnly;

#[bombay::actor]
impl LocalOnly {
    #[bombay(permission = "stop")]
    fn halt(&mut self) {}
}

#[derive(Default)]
struct AssociatedMisplaced;

#[bombay::actor(remote)]
impl AssociatedMisplaced {
    #[bombay(permission = "stop")]
    const MARKER: u8 = 1;

    fn value(&self) -> u8 {
        Self::MARKER
    }
}

#[derive(Default)]
struct ByValueMisplaced;

#[bombay::actor(remote)]
impl ByValueMisplaced {
    #[bombay(permission = "stop")]
    fn consume(self) {}

    fn value(&self) -> u8 {
        1
    }
}

#[derive(Default)]
struct RawReceiveMisplaced;

#[bombay::actor]
impl RawReceiveMisplaced {
    #[bombay(permission = "stop")]
    fn receive(
        &mut self,
        _message: (),
    ) -> bombay::behavior::BehaviorActed<Self> {
        Ok(bombay::behavior::Actions::new())
    }
}

fn main() {}
