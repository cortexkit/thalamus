use serde_json::{json, Value};

pub fn unbase64(text: &str) -> Vec<u8> {
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = Vec::new();
    let mut acc = 0u32;
    let mut bits = 0;
    for c in text.bytes().take_while(|&c| c != b'=') {
        let n = alphabet
            .iter()
            .position(|&v| v == c)
            .expect("fixture base64");
        acc = (acc << 6) | n as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    out
}

pub fn pairs() -> Vec<(Value, Value)> {
    let digest = "00".repeat(32);
    let receipt = "0f5c2d7e-1234-4abc-8def-0123456789ab";
    let ticket = json!({"resolve_generation":0,"P":"p","agent":"a","incarnation":1});
    let fingerprint = json!({"digest":digest,"normalization_version":1,"excluded_additions":[]});
    let refusal = json!({"reason":"invalid_arguments","receipt_id":null,"details":{"kind":"none"}});
    let geometry = json!({"usable_soft":10,"usable_hard":20,"absolute_wall":null,"derivation":"fixture","reserve_accounting":"once_carved"});
    let requests = vec![
        json!({"op":"scope.open","P":"p","agent":"a"}),
        json!({"op":"ticket","P":"p","agent":"a","incarnation":1}),
        json!({"op":"prepare","P":"p","agent":"a","F":fingerprint,"source_segment":{"kind":"inline","segment":{"normalization_version":1,"messages":[],"excluded_additions":[]}},"attempt_id":"attempt","incarnation":1,"admission_ticket":ticket,"ingress":{"boot_id":"boot","watermark":0,"sequence_seen":0,"ownership_id":"owner"},"budget":{"schema_version":1,"geometry":geometry,"envelope":{"kind":"absent","reason":"first"},"intended_normal_projection":{"model":"m","profile":"p","tool_surface":digest,"guidance_surface":digest,"system_surface":digest}}}),
        json!({"op":"resolve","P":"p","agent":"a","incarnation":1,"attempt_id":"attempt","F":fingerprint,"admission_ticket":ticket}),
        json!({"op":"redeem","P":"p","agent":"a","incarnation":1,"observation":{"scanned_identity":null,"scanned_bytes_sha256":null,"scanned_role":null,"scanned_kind":null,"native_user_index":null,"scan_source":{"kind":"no_candidate_block"},"observed_markers":[],"may_have_replied":false,"ack":null},"candidate":null}),
        json!({"op":"release","receipt_id":receipt,"release_attempt_id":"release","incarnation":1,"never_send_proof":{"receipt_id":receipt,"incarnation":1,"aliases":["attempt"],"retries":[],"revocation_id":"revoke"}}),
        json!({"op":"cancel","receipt_id":receipt,"incarnation":1,"assertion":"cancelled_before_delivery"}),
        json!({"op":"begin","attempt":{"predecessor_key":"p","agent":"a","F":fingerprint,"attempt_id":"attempt","incarnation":1},"ticket":ticket,"kind":"source_segment","total_bytes":2,"total_chunks":1,"digest":digest}),
        json!({"op":"put","upload_id":"upload","seq":0,"bytes":"AAE="}),
        json!({"op":"finish","upload_id":"upload","digest":digest}),
        json!({"op":"capacity.begin","P":"p","agent":"a","incarnation":1,"total_bytes":2,"total_chunks":1,"digest":digest,"expected_open":"old-upload"}),
        json!({"op":"capacity.put","upload_id":"upload","seq":0,"bytes":"AAE="}),
        json!({"op":"capacity.finish","upload_id":"upload","digest":digest}),
        json!({"op":"capacity.check","P":"p","agent":"a","incarnation":1,"body":{"kind":"inline","bytes":"AAE="},"model":"m","geometry":geometry}),
    ];
    let results = vec![
        json!({"kind":"OPENED","incarnation":1,"lineage_id":"lineage","resolve_generation":0,"created":false}),
        json!({"kind":"ISSUED","ticket":ticket}),
        json!({"attempt_outcome":{"kind":"REFUSED","refusal":refusal,"negative":{"kind":"tombstone_row","attempt_id":"attempt","incarnation":1}},"p_fence":{"kind":"none"},"fence_generation":0}),
        json!({"kind":"RESOLVED","attempt_outcome":null,"p_fence":{"kind":"none"},"fence_generation":0,"resolve_generation":0}),
        json!({"kind":"UNRECOGNIZED","receipt_id":receipt,"cause":"no_marker"}),
        json!({"kind":"RELEASED","receipt_id":receipt,"already_released":false,"fence_generation":0}),
        json!({"kind":"RECORDED","receipt_id":receipt,"receipt_state":"SEALED"}),
        json!({"kind":"BEGUN","upload_id":"upload"}),
        json!({"kind":"STORED","seq":0,"chunk_digest":digest}),
        json!({"kind":"FINISHED","upload":{"upload_id":"upload","digest":digest,"total_bytes":2}}),
        json!({"kind":"BEGUN","upload_id":"upload"}),
        json!({"kind":"STORED","seq":0,"chunk_digest":digest}),
        json!({"kind":"FINISHED","upload":{"upload_id":"upload","digest":digest,"total_bytes":2}}),
        json!({"kind":"REFUSED","refusal":refusal}),
    ];
    let mut pairs = Vec::new();
    for (request, result) in requests.into_iter().zip(results) {
        let op = request["op"].as_str().unwrap();
        pairs.push((request.clone(), json!({op:{"result":result}})));
        let negative = match op {
            "prepare" => result,
            "resolve" => {
                json!({"kind":"REFUSED","refusal":refusal,"p_fence":{"kind":"none"},"fence_generation":0,"resolve_generation":0})
            }
            _ => json!({"kind":"REFUSED","refusal":refusal}),
        };
        pairs.push((request.clone(), json!({op:{"result":negative}})));
    }
    let mut prepared_request = pairs
        .iter()
        .find(|(r, _)| r["op"] == "prepare")
        .unwrap()
        .0
        .clone();
    prepared_request["source_segment"] = json!({"kind":"ref","upload":{"upload_id":"retained-source","digest":digest,"total_bytes":2}});
    pairs.push((prepared_request.clone(), json!({"prepare":{"result":{"attempt_outcome":{"kind":"REDEEMED","receipt_id":receipt,"successor_key":"successor"},"p_fence":{"kind":"REDEEMED","successor_key":"successor"},"fence_generation":2}}})));
    pairs.push((prepared_request, json!({"prepare":{"result":{"attempt_outcome":{"kind":"REFUSED","refusal":refusal,"negative":{"kind":"generation_fence","incarnation":1,"invalidated_ticket_generation":0,"fenced_by":2}},"p_fence":{"kind":"none"},"fence_generation":2}}})));
    let capacity: Value = serde_json::from_str(include_str!(
        "../../../../../docs/contracts/d5-preservation/55f7a8771/capacity-estimate-vectors-v1.json"
    ))
    .unwrap();
    for group in ["capacity_begin_vectors", "capacity_check_vectors"] {
        for vector in capacity[group].as_array().unwrap() {
            if vector["id"] == "C11_invalid_model" {
                let bytes = unbase64(vector["request_bytes_base64"].as_str().unwrap());
                assert!(
                    serde_json::from_slice::<thalamus_core::d5_protocol::LineageRequest>(&bytes)
                        .is_err(),
                    "empty model cannot enter the typed client"
                );
                continue;
            }
            pairs.push((
                serde_json::from_slice(&unbase64(vector["request_bytes_base64"].as_str().unwrap()))
                    .unwrap(),
                serde_json::from_slice(&unbase64(
                    vector["expected_bytes_base64"].as_str().unwrap(),
                ))
                .unwrap(),
            ));
        }
    }
    let redeem: Value = serde_json::from_str(include_str!(
        "../../../../thalamus-core/tests/fixtures/d5-r47/compact_redeem_vectors.json"
    ))
    .unwrap();
    for vector in redeem["vectors"].as_array().unwrap() {
        pairs.push((
            serde_json::from_slice(&unbase64(vector["request_bytes_base64"].as_str().unwrap()))
                .unwrap(),
            serde_json::from_slice(&unbase64(vector["expected_bytes_base64"].as_str().unwrap()))
                .unwrap(),
        ));
    }
    pairs
}
