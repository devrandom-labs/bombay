//! A search actor run as a pool: four workers behind one bounded queue.

use bombay::prelude::*;

/// Counts how often a letter occurs in a document.
#[derive(Clone, Debug, Default)]
struct Search;

#[bombay::actor]
impl Search {
    /// Count the occurrences of `needle` in `document`.
    #[allow(
        clippy::unused_self,
        reason = "an actor method receives its actor even when it holds no state"
    )]
    #[allow(
        clippy::needless_pass_by_value,
        reason = "a call message owns its arguments, so the method receives the document by value"
    )]
    fn matches(&self, document: String, needle: char) -> usize {
        document
            .chars()
            .filter(|character| *character == needle)
            .count()
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn core::error::Error>> {
    let app = App::new().actor(Search.workers(4)).start().await?;
    let search: ActorRef<Search> = app.actor();

    let matches = search.matches(String::from("bombay behavior"), 'b').await?;
    assert_eq!(matches, 3);
    println!("search matches: {matches}");

    app.shutdown().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::Search;

    #[test]
    fn the_search_method_runs_without_a_runtime() {
        assert_eq!(Search.matches(String::from("bombay behavior"), 'b'), 3);
    }
}
