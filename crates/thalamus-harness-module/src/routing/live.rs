use super::*;
use std::path::PathBuf;
use subc_client_rs::ConsumerIdentity;
use subc_protocol::{BindIdentity, Flags, Frame, FrameType, Priority, RouteTarget};
use subc_transport::{auth::authenticate_client, connection_file, read_frame, write_frame};

pub(super) struct Live {
    connection: PathBuf,
    root: PathBuf,
    identity: Option<ConsumerIdentity>,
}
impl Live {
    pub(super) fn new(
        connection: PathBuf,
        root: PathBuf,
        nonce: Option<&subc_os::LaunchNonce>,
    ) -> Self {
        Self {
            connection,
            root,
            identity: nonce.map(|nonce| ConsumerIdentity {
                module_id: crate::MODULE_ID.into(),
                launch_nonce: nonce.value().into(),
            }),
        }
    }

    async fn connect(&self) -> Option<tokio::net::TcpStream> {
        self.identity.as_ref()?;
        let config = connection_file::read(&self.connection).ok()?;
        let endpoint = config.endpoints.first()?;
        let mut stream = tokio::net::TcpStream::connect((endpoint.host.as_str(), endpoint.port))
            .await
            .ok()?;
        authenticate_client(&mut stream, &config, TIMEOUT)
            .await
            .ok()?;
        Some(stream)
    }
}

fn provider(catalog: &Value) -> Option<String> {
    let modules = catalog["modules"].as_array()?;
    let mut providers = modules.iter().filter(|row| {
        row["capabilities"]["provides"]
            .as_array()
            .is_some_and(|caps| caps.iter().any(|c| c == "routing/v1"))
    });
    let module = providers.next()?["module_id"].as_str()?.to_owned();
    if providers.next().is_some() {
        None
    } else {
        Some(module)
    }
}

fn frame(ty: FrameType, channel: u16, epoch: u32, corr: u64, body: Vec<u8>) -> Option<Frame> {
    Frame::build(
        ty,
        Flags::new(false, Priority::Interactive, false),
        channel,
        epoch,
        corr,
        body,
    )
    .ok()
}

async fn exchange(stream: &mut tokio::net::TcpStream, request: Frame) -> Result<Value, Value> {
    write_frame(stream, &request)
        .await
        .map_err(|_| Value::Null)?;
    loop {
        let reply = read_frame(stream)
            .await
            .map_err(|_| Value::Null)?
            .ok_or(Value::Null)?;
        if reply.header.ty == FrameType::Ping {
            let pong = frame(
                FrameType::Pong,
                reply.header.channel,
                reply.header.epoch,
                reply.header.corr,
                vec![],
            )
            .ok_or(Value::Null)?;
            write_frame(stream, &pong).await.map_err(|_| Value::Null)?;
        } else if reply.header.channel == request.header.channel
            && reply.header.epoch == request.header.epoch
            && reply.header.corr == request.header.corr
        {
            let value = serde_json::from_slice(&reply.body).map_err(|_| Value::Null)?;
            return match reply.header.ty {
                FrameType::Response => Ok(value),
                FrameType::Error => Err(value),
                _ => Err(Value::Null),
            };
        }
    }
}

async fn call_stream(
    stream: &mut tokio::net::TcpStream,
    root: &std::path::Path,
    identity: ConsumerIdentity,
    module: &str,
    method: &str,
    params: Value,
) -> Result<Value, Value> {
    // The launch nonce proves this module's identity to the daemon. Omit scope
    // and caller overrides so the provider sees the runner module, not its client.
    let open = json!({"op":"route.open", "target":RouteTarget::ManagementSurface { module_id:module.into() },
        "identity":BindIdentity::new(root.to_path_buf(), "thalamus-harness", "account-routing"), "consumer_identity":identity});
    let route = exchange(
        stream,
        frame(FrameType::Request, 0, 0, 1, open.to_string().into_bytes()).ok_or(Value::Null)?,
    )
    .await?;
    let channel = route["route_channel"]
        .as_u64()
        .and_then(|n| u16::try_from(n).ok())
        .filter(|n| *n != 0)
        .ok_or(Value::Null)?;
    let epoch = route["route_epoch"]
        .as_u64()
        .and_then(|n| u32::try_from(n).ok())
        .ok_or(Value::Null)?;
    let body = json!({"method":method,"params":params});
    let reply = exchange(
        stream,
        frame(
            FrameType::Request,
            channel,
            epoch,
            2,
            body.to_string().into_bytes(),
        )
        .ok_or(Value::Null)?,
    )
    .await?;
    if reply.as_object().is_none_or(|o| o.len() != 1) {
        return Err(Value::Null);
    }
    reply.get("result").cloned().ok_or(Value::Null)
}

#[async_trait]
impl Provider for Live {
    async fn discover(&self) -> Option<String> {
        let mut stream = self.connect().await?;
        let catalog = exchange(
            &mut stream,
            frame(
                FrameType::Request,
                0,
                0,
                1,
                br#"{"op":"catalog.list"}"#.to_vec(),
            )?,
        )
        .await
        .ok()?;
        provider(&catalog)
    }

    async fn call(&self, module: &str, method: &str, params: Value) -> Result<Value, Value> {
        let identity = self.identity.clone().ok_or(Value::Null)?;
        let mut stream = self.connect().await.ok_or(Value::Null)?;
        call_stream(&mut stream, &self.root, identity, module, method, params).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn provider_receives_attested_runner_route_without_scope_or_caller() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = tokio::spawn(async move {
            let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
            call_stream(&mut stream, std::path::Path::new("/project"), ConsumerIdentity {
                module_id: crate::MODULE_ID.into(), launch_nonce: "launch-proof".into(),
            }, "router", "route.account_for", json!({"provider":"anthropic","model":"opus","conversation_key":"s","admission_id":"id"})).await
        });
        let (mut server, _) = listener.accept().await.unwrap();
        let open = read_frame(&mut server).await.unwrap().unwrap();
        let body: Value = serde_json::from_slice(&open.body).unwrap();
        assert_eq!(
            body["target"],
            json!({"kind":"management_surface","module_id":"router"})
        );
        assert_eq!(
            body["consumer_identity"],
            json!({"module_id":crate::MODULE_ID,"launch_nonce":"launch-proof"})
        );
        assert!(body.get("scope").is_none());
        assert!(body.get("caller").is_none());
        write_frame(
            &mut server,
            &frame(
                FrameType::Response,
                0,
                0,
                open.header.corr,
                json!({"route_channel":7,"route_epoch":1})
                    .to_string()
                    .into_bytes(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
        let request = read_frame(&mut server).await.unwrap().unwrap();
        assert_eq!(request.header.channel, 7);
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        assert_eq!(body["method"], "route.account_for");
        assert!(body["params"].get("caller").is_none());
        write_frame(
            &mut server,
            &frame(
                FrameType::Error,
                7,
                1,
                request.header.corr,
                json!({"code":"account_hold","message":"wait","detail":{"until_ms":5000}})
                    .to_string()
                    .into_bytes(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(
            client.await.unwrap().unwrap_err()["detail"]["until_ms"],
            5000
        );
    }
    #[test]
    fn catalog_requires_exactly_one_capability_provider() {
        assert_eq!(provider(&json!({"modules":[]})), None);
        let row = json!({"module_id":"router","capabilities":{"provides":["routing/v1"]}});
        assert_eq!(
            provider(&json!({"modules":[row.clone()]})),
            Some("router".into())
        );
        assert_eq!(provider(&json!({"modules":[row.clone(),row]})), None);
        assert_eq!(
            provider(&json!({"modules":[{"module_id":"router","roles":[{"role":"routing"}]}]})),
            None
        );
    }
}
