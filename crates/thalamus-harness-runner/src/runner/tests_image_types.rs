//! Which picture types the chat's model takes goes with each call that the model makes, so that
//! the tool's provider can answer with a smaller picture than a PNG.
use super::effort_catalog::{tests::Fusiform, Catalog};
use super::plan_notes::RunStart;
use super::tests_pre_tool::{call, Rig};
use super::*;
use std::sync::Arc;

/// A chat with a running turn, in front of a model catalog.
async fn chat() -> (Rig, Arc<Fusiform>) {
    let catalog = Arc::new(Fusiform::default());
    let rig = Rig::with(Vec::new(), |f, _| {
        f.runner.set_effort_catalog(Catalog::new(catalog.clone()));
    })
    .await;
    (rig, catalog)
}

/// The turn goes on with `model`, of which the catalog says `formats`.
async fn goes_on_with(rig: &Rig, catalog: &Fusiform, model: &str, formats: Option<Value>) {
    let row = formats.map(|formats| ("capability.image_formats".to_owned(), formats));
    *catalog.media.lock().unwrap() = row.into_iter().collect();
    rig.f
        .runner
        .run_start_reconcile(&rig.reference, Some(model), None, RunStart::Runner)
        .await
        .unwrap();
}

/// Call `number` as its provider got it.
async fn sent(rig: &Rig, number: u32) -> Value {
    let request = call(number);
    rig.settle(request.clone()).await;
    let requests = rig.f.provider.requests.lock().unwrap();
    let mut calls = requests
        .iter()
        .filter(|(_, body)| body["call_key"] == request["call_key"]);
    let (_, body) = calls.next().expect("the call reached its provider");
    assert!(calls.next().is_none(), "the call was sent twice");
    body.clone()
}

#[tokio::test]
async fn a_call_names_the_picture_types_of_the_model_that_made_it() {
    let (rig, catalog) = chat().await;
    let all = json!(["image/png", "image/jpeg", "image/webp"]);
    goes_on_with(&rig, &catalog, "anthropic/opus", Some(all.clone())).await;
    assert_eq!(sent(&rig, 1).await["image_types"], all);

    // The catalog may name a type without its first part.
    goes_on_with(&rig, &catalog, "acme/short", Some(json!(["png", "jpg"]))).await;
    let call = sent(&rig, 2).await;
    assert_eq!(call["image_types"], json!(["image/png", "image/jpeg"]));

    goes_on_with(&rig, &catalog, "acme/blind", Some(json!([]))).await;
    assert_eq!(sent(&rig, 3).await["image_types"], json!([]));
}

#[tokio::test]
async fn a_call_says_nothing_of_picture_types_that_nobody_names() {
    let (rig, catalog) = chat().await;
    assert!(sent(&rig, 1).await.get("image_types").is_none());
    let types = Some(json!(["image/webp"]));
    goes_on_with(&rig, &catalog, "anthropic/opus", types).await;
    goes_on_with(&rig, &catalog, "reseller/opus", None).await;
    assert!(sent(&rig, 2).await.get("image_types").is_none());

    // The list of the model before doesn't count for one that the catalog can't be asked about.
    let types = Some(json!(["image/webp"]));
    goes_on_with(&rig, &catalog, "anthropic/opus", types.clone()).await;
    catalog
        .down
        .store(true, std::sync::atomic::Ordering::SeqCst);
    goes_on_with(&rig, &catalog, "acme/new", types).await;
    assert!(sent(&rig, 3).await.get("image_types").is_none());
}
