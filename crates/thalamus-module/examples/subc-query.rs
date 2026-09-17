//! Read-only route query client for a running subc daemon.
//!
//! Usage:
//!   cargo run -p thalamus-module --example subc-query -- \
//!     <connection-file> <management|tool> <module-id> <request-json>
//!   cargo run -p thalamus-module --example subc-query -- \
//!     <connection-file> catalog
//!
//! Examples:
//!   subc-query <conn> catalog
//!   subc-query <conn> management thalamus '{"method":"proxy.status"}'
//!   subc-query <conn> tool magic-context '{"kind":"status"}'

use std::{path::PathBuf, time::Duration};

use serde_json::{json, Value};
use subc_core::{read_frame, write_frame, Frame};
use subc_protocol::{BindIdentity, Flags, FrameType, Priority, RouteTarget};
use subc_transport::{authenticate_client, connection_file};
use tokio::{net::TcpStream, time::timeout};

const IO_TIMEOUT: Duration = Duration::from_secs(10);
const USAGE: &str =
    "usage: subc-query <connection-file> <management|tool> <module-id> <request-json>\n       subc-query <connection-file> catalog";

enum QueryAction {
    Catalog,
    Route { target: RouteTarget, request: Value },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Every argument is read and validated before the first side effect, so a malformed
    // or exploratory invocation cannot open a connection. Worth keeping in that order:
    // this sends live management operations, and the natural way to discover its
    // arguments is to run it wrongly and read what it says. Interleaving a read or a
    // connect among the parsing would make that discovery contact the daemon.
    let mut args = std::env::args_os().skip(1);
    let connection_path = args.next().map(PathBuf::from).ok_or(USAGE)?;
    let target_kind = required_utf8(&mut args)?;

    let query_action = match target_kind.as_str() {
        "catalog" => {
            if args.next().is_some() {
                return Err("unexpected extra argument for catalog query".into());
            }
            QueryAction::Catalog
        }
        "management" => {
            let module_id = required_utf8(&mut args)?;
            let request: Value = serde_json::from_str(&required_utf8(&mut args)?)?;
            if args.next().is_some() {
                return Err("unexpected extra argument".into());
            }
            QueryAction::Route {
                target: RouteTarget::ManagementSurface { module_id },
                request,
            }
        }
        "tool" => {
            let module_id = required_utf8(&mut args)?;
            let request: Value = serde_json::from_str(&required_utf8(&mut args)?)?;
            if args.next().is_some() {
                return Err("unexpected extra argument".into());
            }
            QueryAction::Route {
                target: RouteTarget::ToolProvider { module_id },
                request,
            }
        }
        _ => return Err("target kind must be 'management', 'tool', or 'catalog'".into()),
    };

    let connection = connection_file::read(&connection_path)?;
    let endpoint = connection
        .endpoints
        .first()
        .ok_or("connection file contains no endpoint")?;
    let mut stream = timeout(
        IO_TIMEOUT,
        TcpStream::connect((endpoint.host.as_str(), endpoint.port)),
    )
    .await??;
    authenticate_client(&mut stream, &connection, Duration::from_secs(2)).await?;

    match query_action {
        QueryAction::Catalog => {
            let request = json!({ "op": "catalog.list" });
            let frame = control_request(&mut stream, 1, request).await?;
            let response = response_json(frame)?;
            println!("{}", serde_json::to_string_pretty(&response)?);
        }
        QueryAction::Route { target, request } => {
            let project_root = std::env::current_dir()?;
            let route = open_route(&mut stream, &project_root, target).await?;
            let response = route_request(&mut stream, route, 2, request).await?;
            let result = response.get("result").unwrap_or(&response);
            println!("{}", serde_json::to_string_pretty(result)?);
        }
    }

    Ok(())
}

fn required_utf8(
    args: &mut impl Iterator<Item = std::ffi::OsString>,
) -> Result<String, &'static str> {
    args.next()
        .and_then(|value| value.into_string().ok())
        .ok_or(USAGE)
}

#[derive(Clone, Copy)]
struct Route {
    channel: u16,
    epoch: u32,
}

async fn open_route(
    stream: &mut TcpStream,
    project_root: &std::path::Path,
    target: RouteTarget,
) -> Result<Route, Box<dyn std::error::Error>> {
    let request = json!({
        "op": "route.open",
        "target": target,
        "identity": BindIdentity {
            project_root: project_root.to_path_buf(),
            harness: "thalamus-verify".to_string(),
            session: "thalamus-verify".to_string(),
        },
    });
    let frame = control_request(stream, 1, request).await?;
    let value = response_json(frame)?;
    let channel = value
        .get("route_channel")
        .and_then(Value::as_u64)
        .ok_or("route.open response lacks route_channel")?;
    let epoch = value
        .get("route_epoch")
        .and_then(Value::as_u64)
        .ok_or("route.open response lacks route_epoch")?;
    Ok(Route {
        channel: u16::try_from(channel)?,
        epoch: u32::try_from(epoch)?,
    })
}

async fn control_request(
    stream: &mut TcpStream,
    corr: u64,
    body: Value,
) -> Result<Frame, Box<dyn std::error::Error>> {
    let frame = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        corr,
        serde_json::to_vec(&body)?,
    )?;
    write_frame(stream, &frame).await?;
    read_terminal(stream, 0, 0, corr).await
}

async fn route_request(
    stream: &mut TcpStream,
    route: Route,
    corr: u64,
    body: Value,
) -> Result<Value, Box<dyn std::error::Error>> {
    let frame = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Interactive, false),
        route.channel,
        route.epoch,
        corr,
        serde_json::to_vec(&body)?,
    )?;
    write_frame(stream, &frame).await?;
    response_json(read_terminal(stream, route.channel, route.epoch, corr).await?)
}

async fn read_terminal(
    stream: &mut TcpStream,
    channel: u16,
    epoch: u32,
    corr: u64,
) -> Result<Frame, Box<dyn std::error::Error>> {
    timeout(IO_TIMEOUT, async {
        loop {
            let frame = read_frame(stream)
                .await?
                .ok_or("daemon closed the connection")?;
            if frame.header.channel == channel
                && frame.header.epoch == epoch
                && frame.header.corr == corr
                && matches!(frame.header.ty, FrameType::Response | FrameType::Error)
            {
                return Ok::<_, Box<dyn std::error::Error>>(frame);
            }
        }
    })
    .await?
}

fn response_json(frame: Frame) -> Result<Value, Box<dyn std::error::Error>> {
    let value: Value = serde_json::from_slice(&frame.body)?;
    if frame.header.ty == FrameType::Error {
        return Err(format!("subc returned error: {value}").into());
    }
    Ok(value)
}
