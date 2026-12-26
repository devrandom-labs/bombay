const WORKERS: usize = 2;

#[bombay::main(multi_thread, worker_threads = WORKERS)]
async fn configured() -> Result<u8, std::num::ParseIntError> {
    let parsed: u8 = "7".parse()?;
    Ok(parsed)
}

#[bombay::main]
async fn failing() -> Result<(), Box<dyn std::error::Error>> {
    Err(Box::new(std::io::Error::other("x")))
}

#[bombay::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    bombay::yield_now().await;
    let _ = configured as fn() -> Result<u8, std::num::ParseIntError>;
    let _ = failing as fn() -> Result<(), Box<dyn std::error::Error>>;
    Ok(())
}
