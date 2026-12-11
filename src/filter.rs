//! Topic filters, which subscriptions select their messages with.

/// The filter of a shared subscription, `$share/{group}/{filter}`, or the filter itself.
fn unshared(filter: &str) -> &str {
    filter
        .strip_prefix("$share/")
        .and_then(|shared| shared.split_once('/'))
        .map_or(filter, |(_, filter)| filter)
}

/// Whether a broker accepts a filter.
pub(crate) fn is_valid(filter: &str) -> bool {
    let shared = match filter.strip_prefix("$share/").map(|shared| shared.split_once('/')) {
        None => true,
        Some(None) => false,
        Some(Some((group, _))) => !group.is_empty() && !group.contains(['+', '#']),
    };

    shared && !filter.contains(char::is_control) && rumqttc::valid_filter(unshared(filter))
}

/// Whether a filter starts with a wildcard, which leaves out the broker's own topics, such as `$SYS/uptime`.
fn is_wild(filter: &str) -> bool {
    filter.starts_with(['+', '#'])
}

/// Whether a filter matches `topic`.
pub(crate) fn matches(filter: &str, topic: &str) -> bool {
    let filter = unshared(filter);
    if topic.starts_with('$') && is_wild(filter) {
        return false;
    }

    let mut levels = topic.split('/');
    for pattern in filter.split('/') {
        match (pattern, levels.next()) {
            ("#", _) => return true,
            ("+", Some(_)) => {}
            (pattern, Some(level)) if pattern == level => {}
            _ => return false,
        }
    }

    levels.next().is_none()
}

/// Whether a topic exists that both filters match.
pub(crate) fn overlap(first: &str, second: &str) -> bool {
    let (first, second) = (unshared(first), unshared(second));
    if (first.starts_with('$') && is_wild(second)) || (second.starts_with('$') && is_wild(first)) {
        return false;
    }

    let (mut first, mut second) = (first.split('/'), second.split('/'));
    loop {
        match (first.next(), second.next()) {
            (Some("#"), _) | (_, Some("#")) | (None, None) => return true,
            (Some("+"), Some(_)) | (Some(_), Some("+")) => {}
            (Some(first), Some(second)) if first == second => {}
            _ => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_are_valid() {
        for filter in ["a", "a/+/b", "a/#", "#", "/", "$SYS/#", "$share/workers/a/#"] {
            assert!(is_valid(filter), "`{filter}` should be valid");
        }
        for filter in [
            "",
            "a#",
            "#/a",
            "a+",
            "a\nb",
            "$share/workers",
            "$share/workers/",
            "$share//a",
            "$share/+/a",
        ] {
            assert!(!is_valid(filter), "`{filter}` shouldn't be valid");
        }
    }

    #[test]
    fn filters_match_topics() {
        for (filter, topic) in [
            ("a/b", "a/b"),
            ("a/+", "a/b"),
            ("a/+", "a/"),
            ("+/+", "/b"),
            ("a/#", "a"),
            ("a/#", "a/b/c"),
            ("#", "a/b"),
            ("$SYS/#", "$SYS/uptime"),
            ("$share/workers/a/+", "a/b"),
        ] {
            assert!(matches(filter, topic), "`{filter}` should match `{topic}`");
        }
    }

    #[test]
    fn filters_leave_out_other_topics() {
        for (filter, topic) in [
            ("a/b", "a"),
            ("a", "a/b"),
            ("a/+", "a"),
            ("a/+", "a/b/c"),
            ("a/#", "ab"),
            ("A", "a"),
            ("#", "$SYS/uptime"),
            ("+/uptime", "$SYS/uptime"),
            ("$share/workers/a", "b"),
        ] {
            assert!(!matches(filter, topic), "`{filter}` shouldn't match `{topic}`");
        }
    }

    #[test]
    fn filters_overlap() {
        for (first, second) in [
            ("a", "a"),
            ("a/+", "a/b"),
            ("a/+/c", "a/b/+"),
            ("a/#", "a"),
            ("#", "a/b"),
            ("$share/one/a", "$share/two/a"),
            ("$share/one/#", "a"),
        ] {
            assert!(overlap(first, second), "`{first}` should overlap `{second}`");
            assert!(overlap(second, first), "`{second}` should overlap `{first}`");
        }
    }

    #[test]
    fn filters_keep_apart() {
        for (first, second) in [
            ("a", "b"),
            ("a", "a/b"),
            ("a/+", "a"),
            ("a/+/c", "a/b/d"),
            ("a/#", "b/#"),
            ("#", "$SYS/uptime"),
        ] {
            assert!(!overlap(first, second), "`{first}` shouldn't overlap `{second}`");
            assert!(!overlap(second, first), "`{second}` shouldn't overlap `{first}`");
        }
    }
}
