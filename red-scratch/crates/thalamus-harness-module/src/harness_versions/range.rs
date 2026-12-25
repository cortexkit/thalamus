//! The version ranges npm packages name, in `engines` and `peerDependencies`, as far as such
//! packages use them: comparisons, `^`, `~`, `*` and partial versions, joined by spaces and
//! `||`.

type Numbers = [u64; 3];

/// Whether `version` lies in npm's `range`. `None` when one of the two can't be read.
pub fn in_range(version: &str, range: &str) -> Option<bool> {
    let version = version.strip_prefix('v').unwrap_or(version);
    // A pre-release counts as its release: the packages here name the first release that has
    // what they need, and its pre-releases have it too.
    let (version, given) = numbers(version.split(['-', '+']).next()?)?;
    if given != 3 {
        return None;
    }
    let mut lies_in = false;
    for alternative in range.split("||") {
        let mut all = true;
        // An operator may stand apart from its version.
        let mut operator = String::new();
        for token in alternative.split_whitespace() {
            let token = std::mem::take(&mut operator) + token;
            if token.bytes().all(|byte| b"<>=^~".contains(&byte)) {
                operator = token;
                continue;
            }
            all &= matches(version, &token)?;
        }
        if !operator.is_empty() {
            return None;
        }
        lies_in |= all;
    }
    Some(lies_in)
}

fn matches(version: Numbers, comparison: &str) -> Option<bool> {
    let at = comparison
        .find(|c: char| !"<>=^~".contains(c))
        .unwrap_or(comparison.len());
    let (operator, bound) = comparison.split_at(at);
    let bound = bound.strip_prefix('v').unwrap_or(bound);
    let (from, given) = numbers(bound.split(['-', '+']).next()?)?;
    if given == 0 {
        return Some(true);
    }
    // The first version after those that a partial version such as `1.2` stands for.
    let after = |part: usize| {
        let mut next = [0; 3];
        next[..=part].copy_from_slice(&from[..=part]);
        next[part] += 1;
        next
    };
    let end = after(given - 1);
    Some(match operator {
        "" | "=" => version >= from && version < end,
        ">=" => version >= from,
        "<" => version < from,
        ">" => version >= end,
        "<=" => version < end,
        "~" => version >= from && version < after(given.min(2) - 1),
        "^" => {
            let first = from.iter().position(|number| *number != 0);
            version >= from && version < after(first.unwrap_or(given - 1).min(given - 1))
        }
        _ => return None,
    })
}

/// The numbers of a version and how many of them are given, up to a `*` or `x`.
fn numbers(text: &str) -> Option<(Numbers, usize)> {
    let mut numbers = [0; 3];
    let mut given = 0;
    let mut open = false;
    let parts: Vec<_> = text.split('.').collect();
    if parts.len() > 3 {
        return None;
    }
    for (index, part) in parts.into_iter().enumerate() {
        if matches!(part, "*" | "x" | "X") {
            open = true;
        } else if open {
            return None;
        } else {
            if !part.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            numbers[index] = part.parse().ok()?;
            given += 1;
        }
    }
    Some((numbers, given))
}

#[cfg(test)]
mod tests {
    use super::in_range;

    #[test]
    fn ranges_hold_the_versions_npm_says_they_do() {
        for (range, inside, outside) in [
            (
                ">=22.19.0",
                &["22.19.0", "v24.1.0", "22.19.1"][..],
                &["22.18.9", "20.99.0"][..],
            ),
            (
                ">=0.86.1 <2",
                &["0.86.1", "1.11.0", "1.12.0-beta.1"],
                &["0.86.0", "2.0.0"],
            ),
            ("*", &["0.0.1", "9.9.9"], &[]),
            ("^1.2.3", &["1.2.3", "1.99.0"], &["1.2.2", "2.0.0"]),
            ("^0.29.0", &["0.29.5"], &["0.30.0", "0.28.9"]),
            ("^0.0.3", &["0.0.3"], &["0.0.4"]),
            ("~1.2.3", &["1.2.9"], &["1.3.0"]),
            ("1.x", &["1.0.0", "1.9.1"], &["2.0.0"]),
            ("1.7.0 || >= 1.9", &["1.7.0", "1.9.0"], &["1.8.0"]),
            (">1.2 <=1.4", &["1.3.0", "1.4.9"], &["1.2.9", "1.5.0"]),
        ] {
            for version in inside {
                assert_eq!(in_range(version, range), Some(true), "{version} in {range}");
            }
            for version in outside {
                assert_eq!(
                    in_range(version, range),
                    Some(false),
                    "{version} in {range}"
                );
            }
        }
        for (version, range) in [
            ("1.0", "*"),
            ("1.0.0", "latest"),
            ("1.0.0", ">="),
            ("1.0.0", "=>1"),
        ] {
            assert_eq!(in_range(version, range), None, "{version} in {range}");
        }
    }
}
