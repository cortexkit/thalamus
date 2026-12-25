use std::{cmp::Ordering, fmt};

/// Validate the whole token without normalizing its spelling.
pub fn valid_version_token(token: &str) -> bool {
    token.len() <= 64
        && token
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b".+_-".contains(&byte))
        && !token.ends_with('.')
}

/// Whether a version token can name one directory on every supported platform.
pub fn safe_version_component(token: &str) -> bool {
    if !valid_version_token(token) {
        return false;
    }
    let stem = token
        .split('.')
        .next()
        .unwrap_or_default()
        .to_ascii_uppercase();
    !matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        && !matches!(
            stem.as_bytes(),
            [b'C', b'O', b'M', b'1'..=b'9'] | [b'L', b'P', b'T', b'1'..=b'9']
        )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeVersionError {
    WrongWrapper { expected: &'static str },
    InvalidToken,
}

impl fmt::Display for ProbeVersionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongWrapper { expected } => write!(f, "version probe output must be {expected}"),
            Self::InvalidToken => f.write_str("version probe reported a malformed version token"),
        }
    }
}

impl std::error::Error for ProbeVersionError {}

/// Parse stdout from a successful `claude --version` probe.
pub fn parse_claude_code_version_output(stdout: &str) -> Result<&str, ProbeVersionError> {
    let token =
        stdout
            .trim()
            .strip_suffix(" (Claude Code)")
            .ok_or(ProbeVersionError::WrongWrapper {
                expected: "`<token> (Claude Code)`",
            })?;
    probe_token(token)
}

/// Parse stdout from a successful OpenCode version probe. OpenCode 1 prints its bare version,
/// which is read so that the person can be told which one they have.
pub fn parse_opencode_version_output(stdout: &str) -> Result<&str, ProbeVersionError> {
    let line = stdout.trim();
    let token = match line.strip_prefix("opencode v") {
        Some(token) => token,
        None if compare_versions(line, "2") == Some(Ordering::Less) => line,
        None => {
            return Err(ProbeVersionError::WrongWrapper {
                expected: "`opencode v<token>`",
            })
        }
    };
    probe_token(token)
}

/// Parse stdout from a successful `pi --version` probe.
pub fn parse_pi_version_output(stdout: &str) -> Result<&str, ProbeVersionError> {
    probe_token(stdout.trim())
}

fn probe_token(token: &str) -> Result<&str, ProbeVersionError> {
    valid_version_token(token)
        .then_some(token)
        .ok_or(ProbeVersionError::InvalidToken)
}

/// Compare dot-separated decimal versions. An order tie does not imply exact equality.
pub fn compare_versions(left: &str, right: &str) -> Option<Ordering> {
    fn components(version: &str) -> Option<impl Iterator<Item = &str>> {
        let parts = version.split('.');
        parts
            .clone()
            .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
            .then(|| parts.map(|part| part.trim_start_matches('0')))
    }

    let mut left = components(left)?;
    let mut right = components(right)?;
    loop {
        let a = left.next();
        let b = right.next();
        if a.is_none() && b.is_none() {
            return Some(Ordering::Equal);
        }
        // All-zero and missing components both have no significant digits.
        let (a, b) = (a.unwrap_or_default(), b.unwrap_or_default());
        let order = a.len().cmp(&b.len()).then_with(|| a.cmp(b));
        if order != Ordering::Equal {
            return Some(order);
        }
    }
}
