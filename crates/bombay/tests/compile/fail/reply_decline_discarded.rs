#![deny(unused_must_use)]

fn forget_decline(reply: bombay::Reply<u64>) {
    reply.decline();
}

fn main() {}
