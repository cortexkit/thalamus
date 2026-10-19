use super::*;

/// Keeps ownership of an unread upload until the endpoint has chosen its reply.
pub(super) struct Upload {
    body: Option<Incoming>,
    limit: usize,
    deadline: tokio::time::Instant,
}

impl Upload {
    pub(super) fn new(parts: &hyper::http::request::Parts, body: Incoming) -> Self {
        let limit = if parts.uri.path().starts_with("/bridge/v2/ui/") {
            crate::mc_ui::MAX_BYTES
        } else {
            LIMIT
        };
        let now = tokio::time::Instant::now();
        let deadline = now + Duration::from_secs(1);
        Self {
            body: Some(body),
            limit,
            deadline,
        }
    }

    /// Normal body collection, or a successful event stream, owns the body from here.
    pub(super) fn take(&mut self) -> Incoming {
        self.body.take().expect("upload has one reader")
    }

    pub(super) async fn respond(
        mut self,
        mut reply: Response<ResponseBody>,
    ) -> Response<ResponseBody> {
        if let Some(body) = self.body.take() {
            // Closing a socket with unread request bytes can reset it on macOS,
            // hiding the refusal. Discard frames without parsing or retaining them.
            let drain = async {
                let mut body = Limited::new(body, self.limit);
                while let Some(frame) = body.frame().await {
                    frame?;
                }
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
            };
            if !matches!(
                tokio::time::timeout_at(self.deadline, drain).await,
                Ok(Ok(()))
            ) {
                // Unread upload bytes would be mistaken for the next request,
                // so close the connection instead of allowing HTTP reuse.
                reply
                    .headers_mut()
                    .insert("connection", "close".parse().unwrap());
            }
        }
        reply
    }
}

#[cfg(test)]
mod tests;
