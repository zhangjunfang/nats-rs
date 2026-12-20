//! Subject grammar shared by subscriptions and publications.
//!
//! The rules mirror `server/sublist.go` in nats-server v2.15.4
//! (commit 0045630c9d65e23d6173642b071d4c5d78d0de87).

/// Returns true when `subject` is a valid NATS subscription filter.
pub fn is_valid_subject(subject: &str) -> bool {
    if subject.is_empty() {
        return false;
    }
    let mut saw_full_wildcard = false;
    for token in subject.split('.') {
        if token.is_empty() || saw_full_wildcard {
            return false;
        }
        if token.len() == 1 {
            match token {
                ">" => saw_full_wildcard = true,
                "*" => {}
                " " | "\t" | "\n" | "\r" | "\u{000c}" => return false,
                _ => {}
            }
        } else if token
            .bytes()
            .any(|b| matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0c))
        {
            return false;
        }
    }
    true
}

/// Returns true when `subject` can be used as a literal publication subject.
///
/// nats-server only applies this check when the client negotiated
/// `pedantic:true`; it still consumes the payload after reporting the error.
pub fn is_valid_literal_subject(subject: &str) -> bool {
    for token in subject.split('.') {
        if token.is_empty() || token == "*" || token == ">" {
            return false;
        }
    }
    true
}

/// Returns true when `subject` is a valid publication subject.
pub fn is_valid_publish_subject(subject: &str) -> bool {
    is_valid_subject(subject) && !contains_wildcard(subject)
}

/// Returns true when a token is exactly `*` or `>`.
pub fn contains_wildcard(subject: &str) -> bool {
    subject.split('.').any(|token| token == "*" || token == ">")
}

pub fn tokenize(subject: &str) -> Vec<&str> {
    subject.split('.').collect()
}

/// Match a literal publication subject against a subscription filter.
pub fn subject_matches_filter(subject: &str, filter: &str) -> bool {
    let subject_tokens = tokenize(subject);
    let filter_tokens = tokenize(filter);
    if subject_tokens.iter().any(|token| token.is_empty())
        || filter_tokens.iter().any(|token| token.is_empty())
    {
        return false;
    }
    let mut subject_index = 0;
    for (filter_index, filter_token) in filter_tokens.iter().enumerate() {
        if *filter_token == ">" {
            // `>` must be the terminal token and consumes at least one token.
            return filter_index + 1 == filter_tokens.len() && subject_index < subject_tokens.len();
        }
        if subject_index >= subject_tokens.len() {
            return false;
        }
        if *filter_token == "*" {
            subject_index += 1;
            continue;
        }
        if subject_tokens[subject_index] != *filter_token {
            return false;
        }
        subject_index += 1;
    }
    subject_index == subject_tokens.len()
}

/// Whether a permission filter covers every subject selected by `requested`.
///
/// This mirrors `Sublist.MatchFilter` from nats-server v2.15.4: a permission
/// `foo.*` covers a subscription to `foo.bar` or `foo.*`, but not `foo.>`;
/// a permission `foo.>` covers every valid subscription starting with `foo.`.
pub fn filter_covers(permission: &str, requested: &str) -> bool {
    let permission_tokens = tokenize(permission);
    let requested_tokens = tokenize(requested);
    if permission_tokens.iter().any(|token| token.is_empty())
        || requested_tokens.iter().any(|token| token.is_empty())
    {
        return false;
    }
    covers_tokens(&permission_tokens, &requested_tokens)
}

fn covers_tokens(permission: &[&str], requested: &[&str]) -> bool {
    let Some((first, rest)) = permission.split_first() else {
        return requested.is_empty();
    };
    if *first == ">" {
        return !requested.is_empty();
    }
    let Some((requested_first, requested_rest)) = requested.split_first() else {
        return false;
    };
    match *first {
        "*" => {
            if *requested_first == ">" {
                false
            } else {
                covers_tokens(rest, requested_rest)
            }
        }
        literal => {
            if *requested_first == "*" || *requested_first == ">" {
                false
            } else {
                literal == *requested_first && covers_tokens(rest, requested_rest)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_subjects_match_upstream_rules() {
        for subject in [
            "foo",
            "foo.bar",
            "foo.*",
            "foo.>",
            ">",
            "*",
            "foo.*.bar",
            "foo.bar*",
        ] {
            assert!(is_valid_subject(subject), "{subject}");
        }
        for subject in [
            "",
            "foo..bar",
            ".foo",
            "foo.",
            "foo.>.bar",
            "foo.> .bar",
            "foo.*bar.>x",
        ] {
            if subject == "foo.*bar.>x" {
                // `*bar` and `>x` are literal tokens, not wildcards.
                assert!(is_valid_subject(subject));
            } else {
                assert!(!is_valid_subject(subject), "{subject}");
            }
        }
    }

    #[test]
    fn literal_publication_subjects_reject_wildcard_tokens() {
        assert!(is_valid_literal_subject("foo.bar"));
        assert!(is_valid_literal_subject("foo.*bar"));
        assert!(!is_valid_literal_subject("foo.*"));
        assert!(!is_valid_literal_subject("foo.>"));
        assert!(!is_valid_literal_subject("foo..bar"));
        assert!(!is_valid_publish_subject("foo.>"));
        assert!(is_valid_publish_subject("foo.bar"));
    }

    #[test]
    fn publication_filter_matching_matches_sublist_semantics() {
        assert!(subject_matches_filter("foo.bar", "foo.*"));
        assert!(subject_matches_filter("foo.bar.baz", "foo.>"));
        assert!(subject_matches_filter("foo.bar", ">"));
        assert!(!subject_matches_filter("foo", "foo.>"));
        assert!(!subject_matches_filter("foo.bar.baz", "foo.*"));
        assert!(!subject_matches_filter("bar", "foo.*"));
    }

    #[test]
    fn permission_filters_cover_only_broader_or_equal_requested_filters() {
        assert!(filter_covers("foo.*", "foo.bar"));
        assert!(filter_covers("foo.*", "foo.*"));
        assert!(!filter_covers("foo.*", "foo.>"));
        assert!(filter_covers("foo.>", "foo.*"));
        assert!(filter_covers("foo.>", "foo.bar.baz"));
        assert!(!filter_covers("foo.>", "foo"));
        assert!(filter_covers(">", "foo.*"));
        assert!(!filter_covers("foo.bar", "foo.*"));
        assert!(filter_covers("foo.bar", "foo.bar"));
    }
}
