use serde_json::{json, Value};
use std::collections::BTreeMap;
use subc_protocol::{Flags, Frame, FrameType};

type Frames = Result<Option<Vec<Frame>>, Box<dyn std::error::Error + Send + Sync>>;
type Route = (u16, u32);

#[derive(Default)]
pub(super) struct Fixture {
    calls: BTreeMap<(Route, u64), Asking>,
    withdrawn: BTreeMap<Route, Asking>,
    next: u64,
}

struct Asking {
    original: u64,
    key: String,
    count: usize,
    answers: Vec<Value>,
}

impl Fixture {
    pub(super) fn answer(&mut self, frame: &Frame, flags: Flags) -> Frames {
        let route = (frame.header.channel, frame.header.epoch);
        let corr = frame.header.corr;
        match frame.header.ty {
            FrameType::Request => {
                let body: Value = serde_json::from_slice(&frame.body).unwrap_or_default();
                if body["name"] != "read" {
                    return Ok(None);
                }
                let count = match body["arguments"]["filePath"].as_str() {
                    Some("question") => 1,
                    Some("questions") => 2,
                    Some("take-back") => {
                        let open = self
                            .calls
                            .keys()
                            .find(|(owner, _)| owner == &route)
                            .copied()
                            .expect("a question to take back");
                        self.withdrawn
                            .insert(route, self.calls.remove(&open).unwrap());
                        return Ok(Some(vec![
                            Frame::build(
                                FrameType::Cancel,
                                flags,
                                route.0,
                                route.1,
                                open.1,
                                Vec::new(),
                            )?,
                            response(route, corr, flags, "withdrawn")?,
                        ]));
                    }
                    Some("finish-withdrawn") => {
                        let withdrawn = self.withdrawn.remove(&route).expect("a call to finish");
                        return Ok(Some(vec![
                            response(route, withdrawn.original, flags, "nothing changed")?,
                            response(route, corr, flags, "finished")?,
                        ]));
                    }
                    _ => return Ok(None),
                };
                let asking = Asking {
                    original: corr,
                    key: body["call_key"].as_str().expect("tool call key").into(),
                    count,
                    answers: Vec::new(),
                };
                Ok(Some(vec![self.ask(route, asking, flags)?]))
            }
            FrameType::Response | FrameType::Error => {
                let Some(mut asking) = self.calls.remove(&(route, corr)) else {
                    return Ok(None);
                };
                asking.answers.push(serde_json::from_slice(&frame.body)?);
                if asking.answers.len() == asking.count || frame.header.ty == FrameType::Error {
                    Ok(Some(vec![response(
                        route,
                        asking.original,
                        flags,
                        &json!(asking.answers).to_string(),
                    )?]))
                } else {
                    Ok(Some(vec![self.ask(route, asking, flags)?]))
                }
            }
            _ => Ok(None),
        }
    }

    fn ask(
        &mut self,
        route: Route,
        asking: Asking,
        flags: Flags,
    ) -> Result<Frame, Box<dyn std::error::Error + Send + Sync>> {
        self.next += 1;
        let corr = 100_000 + self.next;
        let body = json!({"method":"elicitation/create", "params":{
            "mode":"form", "message":"Change src/a.rs?",
            "requestedSchema":{"type":"object","properties":{"decision":{"type":"string","enum":["allow","deny"]}},"required":["decision"],"additionalProperties":false},
            "_meta":{"cortexkit/harness-permission":{"version":1,"in_reply_to":asking.original,"call_key":asking.key,"permission":"edit","patterns":["src/a.rs"],"always":["*"],"metadata":{},"exception":false}},
        }});
        self.calls.insert((route, corr), asking);
        Ok(Frame::build(
            FrameType::Request,
            flags,
            route.0,
            route.1,
            corr,
            body.to_string().into_bytes(),
        )?)
    }
}

fn response(
    route: Route,
    corr: u64,
    flags: Flags,
    text: &str,
) -> Result<Frame, subc_protocol::FrameBuildError> {
    let result = json!({"content":[{"type":"text","text":text}],"isError":false});
    Frame::build(
        FrameType::Response,
        flags,
        route.0,
        route.1,
        corr,
        result.to_string().into_bytes(),
    )
}
