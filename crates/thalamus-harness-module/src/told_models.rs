//! What each host told its programs of a running turn's model, in the order in which the
//! runner said it ([`crate::runner::host::Host::offer_run_model`]).
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// The newest thing a session's program was told, by the runner's generation.
#[derive(Default)]
struct Told {
    run_id: String,
    generation: u64,
    taken_back: bool,
}

#[derive(Default)]
pub(crate) struct ToldModels(Mutex<HashMap<String, Arc<tokio::sync::Mutex<Told>>>>);

impl ToldModels {
    /// Run `tell`, unless something newer was told already: a later generation, or for an
    /// offer the end of the same one. One session is told one thing at a time.
    pub(crate) async fn tell<E>(
        &self,
        reference: &str,
        run_id: &str,
        generation: u64,
        taken_back: bool,
        tell: impl std::future::Future<Output = Result<(), E>>,
    ) -> Result<(), E> {
        let told = self
            .0
            .lock()
            .unwrap()
            .entry(reference.to_owned())
            .or_default()
            .clone();
        let mut told = told.lock().await;
        let overtaken = told.run_id == run_id
            && (told.generation > generation
                || told.generation == generation && told.taken_back && !taken_back);
        if overtaken {
            return Ok(());
        }
        tell.await?;
        *told = Told {
            run_id: run_id.to_owned(),
            generation,
            taken_back,
        };
        Ok(())
    }

    /// Whether the session's program was told of another model for `run_id`, so that a
    /// request of the run can come with a model that isn't the run's any more.
    pub(crate) async fn any(&self, reference: &str, run_id: &str) -> bool {
        let told = self.0.lock().unwrap().get(reference).cloned();
        match told {
            Some(told) => told.lock().await.run_id == run_id,
            None => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_overtaken_offer_is_never_told() {
        let told = ToldModels::default();
        let heard = Mutex::new(Vec::new());
        let (told, heard) = (&told, &heard);
        let say = |generation: u64, back: bool, word: &'static str| {
            told.tell("ses", "run_1", generation, back, async move {
                heard.lock().unwrap().push(word);
                Ok::<_, ()>(())
            })
        };
        assert!(!told.any("ses", "run_1").await);
        say(2, false, "second").await.unwrap();
        say(1, false, "first, late").await.unwrap();
        say(2, true, "second, back").await.unwrap();
        say(2, false, "second, late").await.unwrap();
        say(3, false, "third").await.unwrap();
        assert_eq!(*heard.lock().unwrap(), ["second", "second, back", "third"]);
        assert!(told.any("ses", "run_1").await);
        assert!(!told.any("ses", "run_2").await);
    }

    #[tokio::test]
    async fn an_offer_that_failed_is_told_again() {
        let told = ToldModels::default();
        let failed: Result<(), &str> = told
            .tell("ses", "run_1", 1, true, async { Err("away") })
            .await;
        assert_eq!(failed, Err("away"));
        assert!(!told.any("ses", "run_1").await);
        told.tell("ses", "run_1", 1, false, async { Ok::<_, &str>(()) })
            .await
            .unwrap();
        assert!(told.any("ses", "run_1").await);
    }
}
