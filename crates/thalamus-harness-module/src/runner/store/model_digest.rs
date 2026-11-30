//! A table of per-message model-view digests that OpenCode 1's plugin compared with its
//! host's copies before the first model call after a start. No current host makes that
//! check, so the digest rows are obsolete. Module startup reclaims them
//! ([`super::Store::reclaim_unread_rows`]).
//!
//! The migration that creates it stays, under its own namespace, so every store keeps
//! the schema the shipped chain recorded.
