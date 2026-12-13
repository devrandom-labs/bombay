//! A search actor run as a supervised pool: two workers behind one bounded
//! FIFO queue, with automatic worker replacement after panics.

use bombay::prelude::*;
use bombay::{ActorFailureAssessment, RetirementAssessment};

/// Counts how often a letter occurs in a non-empty document.
#[derive(Clone, Debug, Default)]
struct Search;

#[bombay::actor]
impl Search {
    /// Count the occurrences of `needle` in `document`.
    ///
    /// # Panics
    /// When `document` is empty.
    #[allow(
        clippy::unused_self,
        reason = "an actor method receives its actor even when it holds no state"
    )]
    #[allow(
        clippy::needless_pass_by_value,
        reason = "a call message owns its arguments, so the method receives the document by value"
    )]
    fn matches(&self, document: String, needle: char) -> usize {
        assert!(!document.is_empty(), "a search document cannot be empty");
        document
            .chars()
            .filter(|character| *character == needle)
            .count()
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn core::error::Error>> {
    let app = App::new()
        .actor(Search.workers(2).supervise())
        .start()
        .await?;
    let search: ActorRef<Search> = app.actor();

    let matches = search.matches(String::from("bombay behavior"), 'b').await?;
    assert_eq!(matches, 3);
    println!("search matches: {matches}");

    // Three panics on a two-worker pool exceed the initial worker count, so at
    // least one replacement worker runs while each role stays within
    // `Pooled::DEFAULT_RESTART_LIMIT` (3 restarts in 5 seconds).
    for attempt in 1..=3_u8 {
        let failed = search.matches(String::new(), 'b').await;
        println!("poison search {attempt}: {failed:?}");
        assert!(matches!(failed, Err(LocalCallError::Unanswered)));
    }

    let recovered = search.matches(String::from("bombay pool"), 'o').await?;
    assert_eq!(recovered, 3);
    println!("recovered matches: {recovered}");

    // The report keeps the recovered worker failures visible.
    let report = app.shutdown_with_report().await?;
    assert_eq!(report.actors().len(), 2);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::FailuresFound
    );
    println!("shutdown: {:?}", report.assessment());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::Search;

    #[test]
    fn the_search_method_runs_without_a_runtime() {
        assert_eq!(Search.matches(String::from("bombay behavior"), 'b'), 3);
    }

    #[test]
    #[should_panic(expected = "a search document cannot be empty")]
    fn an_empty_document_panics_the_worker_method() {
        let _ = Search.matches(String::new(), 'b');
    }
}
