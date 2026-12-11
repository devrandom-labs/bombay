struct Vault;

#[bombay::actor]
impl Vault {
    unsafe fn open(&self) -> u64 {
        1
    }
}

fn main() {}
