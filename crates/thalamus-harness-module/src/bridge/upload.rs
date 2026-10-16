use super::*;

/// Keeps ownership of an unread upload until the endpoint has chosen its reply.
pub(super) struct Upload {
    body: Option<Incoming>,
    limit: usize,
    deadline: tokio::time::Instant,
}

impl Upload {
    pub(super) fn new(parts: &hyper::http::request::Parts, body: Incoming) -> Self {
        let mc = parts.uri.path().starts_with("/bridge/v2/mc/");
        let limit = if mc {
            crate::mc_relay::MAX_BYTES
        } else if parts.uri.path().starts_with("/bridge/v2/ui/") {
            crate::mc_ui::MAX_BYTES
        } else {
            LIMIT
        };
        let now = tokio::time::Instant::now();
        let mut deadline = now + Duration::from_secs(1);
        if parts.uri.path() == "/bridge/v2/mc/request" {
            if let Some(ms) = parts
                .headers
                .get("x-thalamus-deadline-ms")
                .and_then(|h| h.to_str().ok())
                .and_then(|h| h.parse::<u64>().ok())
            {
                let remaining = ms.saturating_sub(crate::now().0);
                if let Some(owner) = now.checked_add(Duration::from_millis(remaining)) {
                    deadline = deadline.min(owner);
                }
            }
        }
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
