//! Whitebox tests of what an application that never becomes ready leaves behind.

use core::future::ready;
use core::time::Duration;

use tokio::sync::mpsc;
use tokio::time::timeout;

use crate::StartupError;
use crate::application::App;

const BOUND: Duration = Duration::from_secs(10);
/// How many actors report their retirement.
const ACTORS: usize = 2;

struct First {
    retired: mpsc::Sender<&'static str>,
}

#[bombay::actor]
impl First {
    fn touch(&mut self) {}
}

impl Drop for First {
    fn drop(&mut self) {
        let _unheard = self.retired.try_send("first");
    }
}

struct Second {
    retired: mpsc::Sender<&'static str>,
}

#[bombay::actor]
impl Second {
    fn touch(&mut self) {}
}

impl Drop for Second {
    fn drop(&mut self) {
        let _unheard = self.retired.try_send("second");
    }
}

/// Every actor's name in the order it was dropped, once all of them are gone.
async fn order(mut retired: mpsc::Receiver<&'static str>) -> Vec<&'static str> {
    timeout(BOUND, async {
        let mut names = Vec::new();
        while let Some(name) = retired.recv().await {
            names.push(name);
        }
        names
    })
    .await
    .expect("every actor retires")
}

#[tokio::test]
async fn dropping_an_open_application_retires_its_actors_in_reverse() {
    let (retired, dropped) = mpsc::channel(ACTORS);
    let mut app = App::begin().open().await.expect("the application opens");
    let first = First {
        retired: retired.clone(),
    };
    let _first = app.actor(first).await.expect("the first actor starts");
    let _second = app
        .actor(Second { retired })
        .await
        .expect("the second actor starts");

    drop(app);

    assert_eq!(order(dropped).await, ["second", "first"]);
}

#[tokio::test]
async fn a_refused_registration_retires_the_earlier_ones_in_reverse() {
    let (retired, dropped) = mpsc::channel(ACTORS);
    let mut app = App::begin().open().await.expect("the application opens");
    let first = First {
        retired: retired.clone(),
    };
    let _first = app.actor(first).await.expect("the first actor starts");
    let second = Second {
        retired: retired.clone(),
    };
    let _second = app.actor(second).await.expect("the second actor starts");
    let (unwatched, _names) = mpsc::channel(ACTORS);

    let refused = app.actor(First { retired: unwatched }).await;

    drop(retired);
    assert!(
        matches!(&refused, Err(StartupError::DuplicateActor { started, .. }) if started.actors().len() == 2),
        "expected DuplicateActor with two retired actors, got {:?}",
        refused.err()
    );
    assert_eq!(order(dropped).await, ["second", "first"]);
    let later = app.ready().await;
    assert!(
        matches!(later, Err(StartupError::RolledBack)),
        "expected RolledBack, got {later:?}"
    );
}

/// Defect inversion: keeping the application open would let a later registration run beside
/// the claims of an entry that never started.
#[tokio::test(flavor = "current_thread")]
async fn a_registration_whose_future_is_dropped_rolls_the_application_back() {
    let (retired, dropped) = mpsc::channel(ACTORS);
    let mut app = App::begin().open().await.expect("the application opens");
    let first = First {
        retired: retired.clone(),
    };
    let _first = app.actor(first).await.expect("the first actor starts");

    tokio::select! {
        biased;
        started = app.actor(Second { retired }) => {
            panic!("one poll cannot start an actor, got {:?}", started.map(|_actor| ()));
        }
        () = ready(()) => {}
    }

    let mut names = order(dropped).await;
    names.sort_unstable();
    assert_eq!(names, ["first", "second"]);
    let later = app.ready().await;
    assert!(
        matches!(later, Err(StartupError::RolledBack)),
        "expected RolledBack, got {later:?}"
    );
}
