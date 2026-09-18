//! Scripted fit-only responses for gateway HTTP tests, not an MC estimator.

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[allow(dead_code)]
#[path = "vectors.rs"]
mod vectors;

pub fn response(request: &Value) -> Option<Value> {
    let op = request["op"].as_str()?;
    let result = match op {
        "scope.open" => {
            assert!(request["P"].as_str().is_some_and(|s| !s.is_empty()));
            assert!(request["agent"].as_str().is_some_and(|s| !s.is_empty()));
            json!({"kind":"OPENED","incarnation":1,"lineage_id":"scripted-http-lineage","resolve_generation":0,"created":false})
        }
        "resolve" => {
            json!({"kind":"RESOLVED","attempt_outcome":null,"p_fence":{"kind":"none"},"fence_generation":0,"resolve_generation":0})
        }
        "capacity.check" => {
            assert_eq!(request["incarnation"], 1);
            assert_eq!(request["body"]["kind"], "inline");
            let body = vectors::unbase64(request["body"]["bytes"].as_str().unwrap());
            let parsed: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(parsed["model"], "claude-haiku-4-5");
            assert_eq!(request["model"], "anthropic/claude-haiku-4-5");
            assert!(!parsed["messages"].as_array().unwrap().is_empty());
            let geometry = json!({"usable_soft":167000,"usable_hard":200000,"absolute_wall":null,"derivation":"claude-code/200000 window; soft = 167000 (harness compaction buffer held back from the window)","reserve_accounting":"none_declared"});
            assert_eq!(request["geometry"], geometry);
            json!({"kind":"CHECKED","estimate":{
                "schema_version":1,"body_sha256":format!("{:x}", Sha256::digest(&body)),"body_bytes":body.len(),
                "model":"anthropic/claude-haiku-4-5","geometry_wire":geometry,"reserve_accounting":"none_declared",
                "estimator":{"identity":"mc-tokenizer","version":"SCRIPTED-fit-only-NOT-measured"},"X":0,
                "R":{"kind":"known","value":{"model":"anthropic/claude-haiku-4-5","tokens":0,"source":"config","units":"tokens"}},
                "soft_bounded":167000,"fit":{"kind":"fits"}
            }})
        }
        _ => return None,
    };
    Some(json!({op:{"result":result}}))
}

pub fn decode_body(request: &Value) -> Vec<u8> {
    vectors::unbase64(request["body"]["bytes"].as_str().unwrap())
}
