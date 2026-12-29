use super::*;
use cortexkit_role_tool_provider::CALL_KEEPALIVE_CAPABILITY;

#[test]
fn keepalive_changes_only_the_undeclared_live_limit() {
    let mut tool: CatalogTool = serde_json::from_value(catalog(3000)["tools"][0].clone()).unwrap();
    for paired in [true, false] {
        assert_eq!(OwnerLane::reply_limit(&tool, &json!({}), paired), 3000);
    }
    tool.reply = None;
    assert_eq!(OwnerLane::deadline(&tool, &json!({})), 120_000);
    assert_eq!(OwnerLane::reply_limit(&tool, &json!({}), true), 86_400_000);
}

async fn paired() -> (OpenedRoute, TcpStream, Value, tempfile::TempDir) {
    sdk::open_with_client(|provider| async move {
        let watch = provider.upgrade.catalog.watch_for_test();
        watch.send_replace(Some(Ok(json!({"modules":[{"module_id":"aft",
            "capabilities":{"provides":[CALL_KEEPALIVE_CAPABILITY]}}]}))));
        provider
            .open_detailed("aft", Some(&test_bind().identity), Some(&scope()))
            .await
            .unwrap()
    })
    .await
}

#[tokio::test]
async fn keepalive_is_correlated_and_cancellation_does_not_close_the_other_call() {
    io_watchdog(async {
        let (mut opened, mut peer, bind, _connection) = paired().await;
        assert!(opened.route.call_keepalive());
        assert!(bind["consumer_capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|name| name == CALL_KEEPALIVE_CAPABILITY));
        let ask = |name: &'static str| {
            let route = opened.route.clone();
            tokio::spawn(async move {
                route
                    .request_tool(json!({"name":name}), PENDING_REQUEST_BUDGET)
                    .await
            })
        };
        let first = ask("bash");
        let one = read_frame(&mut peer).await.unwrap().unwrap();
        let second = ask("read");
        let two = read_frame(&mut peer).await.unwrap().unwrap();
        let frame = |ty, corr, value: Value| {
            Frame::build(ty, Flags(0), 7, 1, corr, value.to_string().into_bytes()).unwrap()
        };
        write_frame(
            &mut peer,
            &frame(
                FrameType::Push,
                two.header.corr,
                json!({"kind":"keepalive"}),
            ),
        )
        .await
        .unwrap();
        first.abort();
        let _ = first.await;
        let cancel = read_frame(&mut peer).await.unwrap().unwrap();
        assert_eq!(cancel.header.ty, FrameType::Cancel);
        assert_eq!(cancel.header.corr, one.header.corr);
        let answer = json!({"result":"read once"});
        write_frame(
            &mut peer,
            &frame(FrameType::Response, two.header.corr, answer.clone()),
        )
        .await
        .unwrap();
        assert_eq!(second.await.unwrap().unwrap(), answer);
        assert!(opened.pushes.try_recv().is_err());
        opened.route.close().await;
    })
    .await;
}
