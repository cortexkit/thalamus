# Recorded provider media refusals

Live media-limit probes recorded 2 December 2026. JSON files are whole response
bodies. The Responses SSE fixture is the two saved error events, not the whole
response stream. The captured request and response IDs and the response creation
timestamp are synthetic; the unused recorded model name is `sample-model`.
The recorded status, error types, codes, parameters, and messages are preserved.
`SHA256SUMS` pins these sanitized files.

| Fixture | Transport and meaning |
| --- | --- |
| `anthropic-count-400.json` | HTTP 400; 601 images, provider maximum 600 |
| `anthropic-request-bytes-413.json` | HTTP 413; request exceeded the size cap |
| `openai-chat-count-400.json` | Chat Completions HTTP 400; `max_images_per_request` |
| `openai-responses-count-200.sse` | Responses HTTP 200; failure arrives as SSE events, which the current module does not read |
| `gemini-count-500.json` | HTTP 500 `INTERNAL`; generic provider failure, not a classifiable media refusal |
