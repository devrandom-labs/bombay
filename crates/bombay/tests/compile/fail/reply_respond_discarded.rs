#![deny(unused_must_use)]

fn forget_answer(reply: bombay::Reply<u64>) {
    reply.respond(1);
}

fn main() {}
