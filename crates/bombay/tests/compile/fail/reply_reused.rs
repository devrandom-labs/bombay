fn answer_twice(reply: bombay::Reply<u64>) -> bombay::ReplyToCaller<u64> {
    let first = reply.respond(1);
    drop(first);
    reply.decline()
}

fn main() {}
