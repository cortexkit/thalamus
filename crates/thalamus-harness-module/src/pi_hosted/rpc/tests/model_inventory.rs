use super::*;

fn notice(message: &str, level: &str) -> Value {
    json!({"type": "extension_ui_request", "method": "notify", "message": message, "notifyType": level})
}

fn reads(pi: &FakePi) -> usize {
    pi.commands
        .lock()
        .unwrap()
        .iter()
        .filter(|command| command["type"] == "get_available_models")
        .count()
}

async fn hold_inventory(pi: &FakePi) -> tokio::task::JoinHandle<Result<Vec<Value>, RpcError>> {
    pi.state.lock().unwrap().hold = Some("get_available_models");
    let rpc = pi.rpc.clone();
    let task = tokio::spawn(async move { rpc.available_models().await });
    tokio::time::timeout(Duration::from_secs(2), async {
        while pi.held.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("Pi received the inventory command");
    task
}

#[tokio::test(start_paused = true)]
async fn pi_model_inventory_uses_cache_until_exact_ready_even_when_models_are_removed() {
    let pi = FakePi::start();
    let old = vec![model("google-platform", "flash")];
    pi.state.lock().unwrap().models = old.clone();
    let started = tokio::time::Instant::now();
    assert_eq!(pi.rpc.available_models().await, Ok(old.clone()));
    assert_eq!(
        pi.rpc.native_provider("google", "flash").await,
        "google-platform"
    );
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "no notice must not delay inventory"
    );
    pi.state.lock().unwrap().models.clear();
    for (text, level) in [
        ("ordinary notice", "info"),
        (MODELS_READY, "warning"),
        ("cortexkit:claustrum-auth:models-ready:v10", "info"),
    ] {
        pi.emit(notice(text, level));
    }
    pi.rpc.get_state().await.unwrap();
    assert_eq!(pi.rpc.available_models().await, Ok(old));
    assert_eq!(reads(&pi), 1);

    pi.emit(notice(MODELS_READY, "info"));
    pi.rpc.get_state().await.unwrap();
    // Removing a paid model must not move its requests to the subscription.
    assert_eq!(
        pi.rpc.native_provider("google", "flash").await,
        "google-platform"
    );
    assert_eq!(reads(&pi), 2);
    assert_eq!(pi.rpc.available_models().await, Ok(vec![]));
    assert_eq!(reads(&pi), 2);
}

#[tokio::test]
async fn pi_model_inventory_discards_an_in_flight_answer_and_coalesces_refreshes() {
    let pi = FakePi::start();
    let old = hold_inventory(&pi).await;
    let models = vec![model("google-platform", "late")];
    pi.state.lock().unwrap().models = models.clone();
    pi.emit(notice(MODELS_READY, "info"));
    pi.release_held().await;
    let (a, b) = tokio::join!(pi.rpc.available_models(), pi.rpc.available_models());
    assert_eq!(old.await.unwrap(), Ok(models.clone()));
    assert_eq!(a, Ok(models.clone()));
    assert_eq!(b, Ok(models));
    assert_eq!(reads(&pi), 2);
}

#[tokio::test]
async fn pi_model_inventory_pending_during_first_rpc_discards_the_provisional_answer() {
    let pi = FakePi::start();
    let task = hold_inventory(&pi).await;
    pi.emit(notice(MODELS_PENDING, "info"));
    pi.release_held().await;
    pi.rpc.get_state().await.unwrap();
    assert!(
        !task.is_finished(),
        "the provisional answer must not satisfy the first read"
    );
    assert_eq!(reads(&pi), 1, "do not poll Pi while it discovers models");

    let models = vec![model("google-platform", "activated")];
    pi.state.lock().unwrap().models = models.clone();
    pi.emit(notice(MODELS_READY, "info"));
    assert_eq!(task.await.unwrap(), Ok(models));
    assert_eq!(reads(&pi), 2);
}

#[tokio::test(start_paused = true)]
async fn pi_model_inventory_pending_times_out_without_stopping_pi_then_recovers() {
    let pi = FakePi::start();
    pi.emit(notice(MODELS_PENDING, "info"));
    pi.rpc.get_state().await.unwrap();
    let started = tokio::time::Instant::now();
    assert_eq!(pi.rpc.available_models().await, Err(RpcError::Timeout));
    assert_eq!(started.elapsed(), COMMAND_DEADLINE);
    assert_eq!(reads(&pi), 0);
    pi.rpc.get_state().await.unwrap();
    pi.state.lock().unwrap().models.clear();
    pi.emit(notice(MODELS_READY, "info"));
    assert_eq!(pi.rpc.available_models().await, Ok(vec![]));
    assert_eq!(reads(&pi), 1);
}

#[tokio::test(start_paused = true)]
async fn pi_model_inventory_pending_ends_immediately_when_stdout_closes() {
    let pi = FakePi::start();
    pi.emit(notice(MODELS_PENDING, "info"));
    pi.rpc.get_state().await.unwrap();
    let started = tokio::time::Instant::now();
    let (result, ()) = tokio::join!(pi.rpc.available_models(), async {
        tokio::task::yield_now().await;
        pi.rpc.end_calls_for_test();
    });
    assert_eq!(result, Err(RpcError::Closed));
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(reads(&pi), 0);
}

#[tokio::test]
async fn pi_model_inventory_cancelled_while_writer_is_blocked_leaves_pipe_open() {
    let (_pi_out, stdout) = tokio::io::duplex(128);
    let (mut stdin, mut pi_in) = tokio::io::duplex(128);
    stdin.write_all(&[b'x'; 128]).await.unwrap();
    let rpc = PiRpc::spawn("blocked", stdout, stdin);
    let mut reading = Box::pin(rpc.available_models());
    tokio::select! {
        biased;
        _ = &mut reading => panic!("the writer should be blocked"),
        _ = tokio::task::yield_now() => {},
    }
    assert_eq!(rpc.calls.lock().unwrap().waiting.len(), 1);
    drop(reading);
    assert!(rpc.calls.lock().unwrap().waiting.is_empty());
    assert!(
        rpc.writer.lock().await.is_some(),
        "no bytes of the command were sent"
    );
    let mut bytes = [0; 128];
    pi_in.read_exact(&mut bytes).await.unwrap();
    assert_eq!(bytes, [b'x'; 128]);
}

#[tokio::test]
async fn pi_model_inventory_cancelled_mid_line_retires_the_pipe() {
    let (_pi_out, stdout) = tokio::io::duplex(128);
    let (stdin, mut pi_in) = tokio::io::duplex(1);
    let rpc = PiRpc::spawn("partial", stdout, stdin);
    let mut reading = Box::pin(rpc.available_models());
    tokio::select! {
        biased;
        _ = &mut reading => panic!("the writer should be blocked after one byte"),
        _ = tokio::task::yield_now() => {},
    }
    drop(reading);
    assert!(rpc.calls.lock().unwrap().waiting.is_empty());
    assert_eq!(rpc.get_state().await, Err(RpcError::Closed));
    let mut bytes = Vec::new();
    pi_in.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes, b"{");
}

#[tokio::test]
async fn pi_model_inventory_cancelled_after_write_leaves_late_reply_unmatched() {
    let pi = FakePi::start();
    let task = hold_inventory(&pi).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(pi.rpc.calls.lock().unwrap().waiting.is_empty());
    pi.release_held().await;
    pi.rpc.get_state().await.unwrap();
    let models = vec![model("google-platform", "new")];
    pi.state.lock().unwrap().models = models.clone();
    assert_eq!(pi.rpc.available_models().await, Ok(models));
    assert_eq!(reads(&pi), 2);
}

/// A Pi without the key plugin never says that its list is complete. What it learned must be
/// read all the same, and only once for each notice.
#[tokio::test]
async fn pi_model_inventory_is_read_again_when_pi_learned_other_models() {
    let pi = FakePi::start();
    let mut revision = pi.rpc.model_revision();
    let heard = Arc::new(AtomicUsize::new(0));
    let hears = heard.clone();
    pi.rpc.on_learned(Arc::new(move || {
        hears.fetch_add(1, Ordering::SeqCst);
    }));
    pi.rpc.available_models().await.unwrap();
    assert_eq!(revision.borrow_and_update().ready_generation(), None);
    let models = vec![model("test", "learned")];
    pi.state.lock().unwrap().models = models.clone();
    pi.emit(notice(MODELS_CHANGED, "info"));
    revision.changed().await.unwrap();
    assert!(revision.borrow_and_update().ready_generation().is_some());
    assert_eq!(pi.rpc.available_models().await, Ok(models.clone()));
    assert_eq!(pi.rpc.available_models().await, Ok(models));
    assert_eq!((reads(&pi), heard.load(Ordering::SeqCst)), (2, 1));
}

/// The first Ready says that the list is complete. A change before it must not have half a
/// list read, whether the plugin has said Pending by then or says it only afterwards.
#[tokio::test]
async fn pi_model_inventory_waits_for_the_key_plugin_whatever_pi_learned_before() {
    for before in [
        [MODELS_PENDING, MODELS_CHANGED],
        [MODELS_CHANGED, MODELS_PENDING],
    ] {
        let pi = FakePi::start();
        for text in before {
            pi.emit(notice(text, "info"));
        }
        pi.rpc.get_state().await.unwrap();
        assert_eq!(pi.rpc.model_revision().borrow().ready_generation(), None);
        let rpc = pi.rpc.clone();
        let listing = tokio::spawn(async move { rpc.available_models().await });
        pi.rpc.get_state().await.unwrap();
        assert_eq!(reads(&pi), 0, "{before:?}: half a list was read");
        let models = vec![model("test", "learned"), model("keys", "one")];
        pi.state.lock().unwrap().models = models.clone();
        pi.emit(notice(MODELS_READY, "info"));
        assert_eq!(listing.await.unwrap(), Ok(models));
        assert_eq!(reads(&pi), 1);
    }
}
