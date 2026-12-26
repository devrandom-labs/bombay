#[bombay::main(current_thread, worker_threads = 2)]
async fn entry() {}

fn main() {
    entry();
}
