//! Import of a person's existing chats into Thalamus.

pub(crate) mod app;
mod install;
mod list;
pub(crate) mod store;
mod view;

pub(crate) use store::MIGRATIONS;

#[cfg(all(test, feature = "test-support"))]
mod tests_real;
#[cfg(all(test, feature = "test-support"))]
mod tests_samples;
