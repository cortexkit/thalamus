//! Thin control client: use the same authenticated wire driver and final-byte
//! validator as the real-daemon tests, rather than approximating either in Python.
#[path = "../../../crates/thalamus-module/tests/common/mod.rs"]
mod common;
mod costs;
mod wire;

use serde_json::{json, Value};
use std::{
    io::{BufRead, Read},
    path::Path,
};
use subc_protocol::{BindIdentity, RouteTarget};

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args[1] == "strip" {
        let mut body = String::new();
        std::io::stdin().read_to_string(&mut body).unwrap();
        println!("{}", serde_json::to_string(&wire::messages(&body)).unwrap());
        return;
    }
    if args[1] == "costs" {
        if let Err(reason) = costs::build_mode() {
            eprintln!("{reason}");
            std::process::exit(2);
        }
        costs::report().await;
        return;
    }
    if args[1] == "validate" {
        for line in std::io::stdin().lock().lines() {
            let path = line.unwrap();
            let bytes = std::fs::read(&path).unwrap();
            let validation = thalamus_core::validate_anthropic_outbound(&bytes);
            println!(
                "{}",
                json!({"valid": validation.is_ok(), "error": validation.err(),
                "markers": thalamus_core::preserved_cache_control_count(&bytes).unwrap(),
                "reduce_surface": format!("{:?}", thalamus_core::classify_ctx_reduce_tool(&serde_json::from_slice(&bytes).unwrap()))})
            );
        }
        return;
    }
    let mut stream = common::connect_consumer(Path::new(&args[2])).await;
    if args[1] == "session-status" {
        let lineage_id = &args[4];
        common::wait_for_catalog(&mut stream, "thalamus", std::time::Duration::from_secs(60)).await;
        let route =
            common::route_open(&mut stream, Path::new(&args[3]), "replay-control", 20).await;
        let reply = common::raw_route_frame(
            &mut stream,
            route,
            21,
            json!({"method":"replay.session_status", "params":{"lineage_id":lineage_id}}),
        )
        .await;
        println!("{}", String::from_utf8_lossy(&reply.body));
    } else if args[1] == "status" {
        common::wait_for_catalog(&mut stream, "thalamus", std::time::Duration::from_secs(60)).await;
        common::wait_for_catalog(
            &mut stream,
            "magic-context",
            std::time::Duration::from_secs(60),
        )
        .await;
        let route =
            common::route_open(&mut stream, Path::new(&args[3]), "replay-control", 10).await;
        println!("{}", common::proxy_status(&mut stream, route, 11).await);
    } else if args[1] == "describe" || args[1] == "guidance" {
        let target = RouteTarget::ToolProvider {
            module_id: "magic-context".into(),
        };
        let session = args.get(4).map(String::as_str).unwrap_or("replay-control");
        let identity = BindIdentity::new(Path::new(&args[3]), "runner", session);
        let open = common::control_rpc(
            &mut stream,
            20,
            json!({"op":"route.open", "target":target, "identity":identity,
                   "role_versions":{"compaction-provider":"v1","tool-provider":"v1"}}),
        )
        .await;
        let body: Value = serde_json::from_slice(&open.body).unwrap();
        if let (Some(channel), Some(epoch)) =
            (body["route_channel"].as_u64(), body["route_epoch"].as_u64())
        {
            let route = common::Route {
                channel: channel as u16,
                epoch: epoch as u32,
            };
            let request = if args[1] == "guidance" {
                // tool.catalog is a tool-provider op: a named request, like a tool call.
                json!({"name":"tool.catalog", "arguments":{"preset":"head","params":{}}})
            } else {
                json!({"method":"role.describe"})
            };
            let reply = common::raw_route_frame(&mut stream, route, 21, request).await;
            if args[1] == "guidance" {
                let value: Value = serde_json::from_slice(&reply.body).unwrap();
                println!(
                    "{}",
                    json!({"frame":format!("{:?}", reply.header.ty), "op":"tool.catalog",
                    "error_code":value["code"], "generation":value["generation"],
                    "tool_count":value["tools"].as_array().map(Vec::len)})
                );
            } else {
                println!("{}", String::from_utf8_lossy(&reply.body));
            }
        } else {
            println!("{body}");
        }
    } else {
        panic!("expected status, describe, or validate");
    }
}
