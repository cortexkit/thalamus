//! Keeping the agent on its request while there is no answer yet.
//!
//! The agent gives up on a request without response headers after five minutes and sends it
//! again. Google may need longer for a long chat, and a wait for an account or for Google to
//! come back can last longer too. So after a while the agent gets the head of a stream, and a
//! comment in it now and then, until the answer is there. A refusal that comes after that ends
//! the stream unfinished; the run then ends with the reason by itself.
use std::future::Future;
use std::io;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::FutureExt;
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Frame;
use hyper::header::CONTENT_TYPE;
use hyper::Response;

use super::{Body, BoxError, Refusal};

/// How long the agent waits for the head of an answer.
const HEAD: u32 = 60;
/// How long the stream stays silent before a comment.
const BEAT: u32 = 20;

type Answer = Result<Response<Body>, Refusal>;

enum Stage {
    Waiting(BoxFuture<'static, Answer>),
    Answering(Body),
}

/// The answer that `answer` comes to, or a stream that waits for it. `second` is how long a
/// second lasts. Dropping the stream drops `answer`, and with it the request to Google.
pub(super) async fn hold(
    second: Duration,
    answer: impl Future<Output = Answer> + Send + 'static,
) -> Answer {
    let mut answer = answer.boxed();
    let stage = tokio::select! {
        biased;
        answer = &mut answer => {
            let answer = answer?;
            if !streams(&answer) {
                return Ok(answer);
            }
            let (head, body) = answer.into_parts();
            return Ok(Response::from_parts(head, stream(second, Stage::Answering(body))));
        }
        () = tokio::time::sleep(second * HEAD) => Stage::Waiting(answer),
    };
    Ok(Response::builder()
        .header(CONTENT_TYPE, "text/event-stream")
        .body(stream(second, stage))
        .expect("a valid stream response"))
}

fn streams(answer: &Response<Body>) -> bool {
    answer
        .headers()
        .get(CONTENT_TYPE)
        .is_some_and(|kind| kind == "text/event-stream")
}

fn stream(second: Duration, stage: Stage) -> Body {
    let frames = futures_util::stream::unfold(Some(stage), move |stage| async move {
        let mut stage = stage?;
        loop {
            let beat = tokio::time::sleep(second * BEAT);
            match &mut stage {
                Stage::Waiting(answer) => tokio::select! {
                    biased;
                    answer = answer => match answer {
                        Ok(answer) => stage = Stage::Answering(answer.into_body()),
                        Err(refusal) => {
                            tracing::info!(target: "antigravity", code = refusal.code,
                                reason = %refusal.message, "a request that waited was refused");
                            let error: BoxError = io::Error::other(refusal.message).into();
                            return Some((Err(error), None));
                        }
                    },
                    () = beat => return Some((Ok(comment()), Some(stage))),
                },
                Stage::Answering(body) => tokio::select! {
                    biased;
                    frame = body.frame() => {
                        let frame = frame?;
                        let next = frame.is_ok().then_some(stage);
                        return Some((frame, next));
                    }
                    () = beat => return Some((Ok(comment()), Some(stage))),
                },
            }
        }
    });
    StreamBody::new(frames).boxed_unsync()
}

/// A comment of an event stream, which its reader skips.
fn comment() -> Frame<Bytes> {
    Frame::data(Bytes::from_static(b": waiting\n\n"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper::StatusCode;

    const SECOND: Duration = Duration::from_millis(1);

    fn event(after: Duration) -> Answer {
        let events = futures_util::stream::once(async move {
            tokio::time::sleep(after).await;
            Ok::<_, BoxError>(Frame::data(Bytes::from_static(b"data: {}\n\n")))
        });
        Ok(Response::builder()
            .header(CONTENT_TYPE, "text/event-stream")
            .body(StreamBody::new(events).boxed_unsync())
            .unwrap())
    }

    fn refused() -> Answer {
        Err(Refusal::new(StatusCode::BAD_REQUEST, "NO", "no"))
    }

    #[tokio::test]
    async fn an_answer_that_comes_late_is_waited_for_with_comments() {
        let waits = Duration::from_millis(400);
        for (before_head, before_body) in [(waits, Duration::ZERO), (Duration::ZERO, waits)] {
            let answer = hold(SECOND, async move {
                tokio::time::sleep(before_head).await;
                event(before_body)
            });
            let body = answer.await.unwrap().into_body().collect().await.unwrap();
            let text = String::from_utf8(body.to_bytes().to_vec()).unwrap();
            let comments = text.strip_suffix("data: {}\n\n").expect("the answer");
            assert!(comments.matches(": waiting\n\n").count() > 3, "{text}");
            assert_eq!(comments.replace(": waiting\n\n", ""), "");
        }
    }

    #[tokio::test]
    async fn a_refusal_keeps_its_status_until_the_head_went_out() {
        let early = hold(SECOND, async { refused() }).await;
        assert_eq!(early.unwrap_err().status, StatusCode::BAD_REQUEST);
        let late = hold(SECOND, async {
            tokio::time::sleep(Duration::from_millis(400)).await;
            refused()
        });
        assert!(late.await.unwrap().into_body().collect().await.is_err());
    }
}
