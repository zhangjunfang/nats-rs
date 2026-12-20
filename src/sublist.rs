//! A token trie for NATS subjects.
//!
//! This follows the matching rules in `server/sublist.go` from nats-server
//! v2.15.4: `*` consumes exactly one token and `>` consumes the remaining
//! (at least one) tokens. Queue subscriptions are grouped by their exact
//! queue name across every matching filter.

use std::collections::{BTreeMap, HashMap};

use crate::subject::{is_valid_subject, tokenize};

#[derive(Debug, Default)]
pub struct Sublist {
    root: Node,
}

#[derive(Debug, Default)]
struct Node {
    next: HashMap<String, Node>,
    pwc: Option<Box<Node>>,
    fwc: Option<Box<Node>>,
    psubs: Vec<u64>,
    qsubs: BTreeMap<String, Vec<u64>>,
}

impl Node {
    fn is_empty(&self) -> bool {
        self.next.is_empty()
            && self.pwc.is_none()
            && self.fwc.is_none()
            && self.psubs.is_empty()
            && self.qsubs.is_empty()
    }

    fn add_subscription(&mut self, id: u64, queue: Option<&str>) {
        match queue {
            Some(queue) => self.qsubs.entry(queue.to_owned()).or_default().push(id),
            None => self.psubs.push(id),
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MatchResult {
    pub psubs: Vec<u64>,
    /// One vector per queue group. A group is the union of all subscriptions
    /// with that queue name that matched the publication subject.
    pub qsubs: Vec<Vec<u64>>,
}

impl MatchResult {
    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.psubs.is_empty() && self.qsubs.is_empty()
    }
}

#[derive(Default)]
struct Collector {
    psubs: Vec<u64>,
    queues: BTreeMap<String, Vec<u64>>,
}

impl Collector {
    fn add_node(&mut self, node: &Node) {
        self.psubs.extend_from_slice(&node.psubs);
        for (name, ids) in &node.qsubs {
            self.queues
                .entry(name.clone())
                .or_default()
                .extend_from_slice(ids);
        }
    }

    fn finish(self) -> MatchResult {
        MatchResult {
            psubs: self.psubs,
            qsubs: self.queues.into_values().collect(),
        }
    }
}

impl Sublist {
    #[cfg(test)]
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a subscription. Invalid filter subjects are rejected, matching
    /// `Sublist.Insert` returning `ErrInvalidSubject`.
    pub fn insert(&mut self, id: u64, subject: &str, queue: Option<&str>) -> Result<(), ()> {
        if !is_valid_subject(subject) {
            return Err(());
        }
        let tokens = tokenize(subject);
        let mut node = &mut self.root;
        let last = tokens.len() - 1;
        for (index, token) in tokens.iter().enumerate() {
            match *token {
                "*" => {
                    node = node
                        .pwc
                        .get_or_insert_with(|| Box::new(Node::default()))
                        .as_mut();
                }
                ">" => {
                    debug_assert_eq!(index, last);
                    node = node
                        .fwc
                        .get_or_insert_with(|| Box::new(Node::default()))
                        .as_mut();
                }
                literal => {
                    node = node.next.entry(literal.to_owned()).or_default();
                }
            }
        }
        node.add_subscription(id, queue);
        Ok(())
    }

    /// Remove a subscription by its identity, pruning empty trie nodes.
    pub fn remove(&mut self, id: u64, subject: &str, queue: Option<&str>) {
        if !is_valid_subject(subject) {
            return;
        }
        let tokens = tokenize(subject);
        let _ = Self::remove_at(&mut self.root, &tokens, id, queue);
    }

    fn remove_at(node: &mut Node, tokens: &[&str], id: u64, queue: Option<&str>) -> (bool, bool) {
        if tokens.is_empty() {
            let changed = match queue {
                Some(queue) => {
                    if let Some(ids) = node.qsubs.get_mut(queue) {
                        let before = ids.len();
                        ids.retain(|candidate| *candidate != id);
                        let changed = ids.len() != before;
                        if ids.is_empty() {
                            node.qsubs.remove(queue);
                        }
                        changed
                    } else {
                        false
                    }
                }
                None => {
                    let before = node.psubs.len();
                    node.psubs.retain(|candidate| *candidate != id);
                    node.psubs.len() != before
                }
            };
            return (changed, node.is_empty());
        }

        let token = tokens[0];
        let rest = &tokens[1..];
        let (changed, empty) = match token {
            "*" => match node.pwc.as_mut() {
                Some(child) => Self::remove_at(child, rest, id, queue),
                None => return (false, node.is_empty()),
            },
            ">" => match node.fwc.as_mut() {
                Some(child) => Self::remove_at(child, rest, id, queue),
                None => return (false, node.is_empty()),
            },
            literal => match node.next.get_mut(literal) {
                Some(child) => Self::remove_at(child, rest, id, queue),
                None => return (false, node.is_empty()),
            },
        };

        if changed && empty {
            match token {
                "*" => node.pwc = None,
                ">" => node.fwc = None,
                literal => {
                    node.next.remove(literal);
                }
            }
        }
        (changed, node.is_empty())
    }

    /// Match a publication subject. Empty tokens yield no matches, as in the
    /// upstream sublist's fast token scan.
    pub fn match_subject(&self, subject: &str) -> MatchResult {
        let tokens = tokenize(subject);
        if tokens.iter().any(|token| token.is_empty()) {
            return MatchResult::default();
        }
        let mut collector = Collector::default();
        Self::collect(&self.root, &tokens, 0, &mut collector);
        collector.finish()
    }

    fn collect(node: &Node, tokens: &[&str], index: usize, collector: &mut Collector) {
        if index == tokens.len() {
            collector.add_node(node);
            return;
        }
        if let Some(fwc) = node.fwc.as_deref() {
            collector.add_node(fwc);
        }
        if let Some(next) = node.next.get(tokens[index]) {
            Self::collect(next, tokens, index + 1, collector);
        }
        if let Some(pwc) = node.pwc.as_deref() {
            Self::collect(pwc, tokens, index + 1, collector);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sorted(mut values: Vec<u64>) -> Vec<u64> {
        values.sort_unstable();
        values
    }

    fn queues(result: &MatchResult) -> Vec<Vec<u64>> {
        result.qsubs.iter().map(|ids| sorted(ids.clone())).collect()
    }

    #[test]
    fn literal_single_and_full_wildcards() {
        let mut sl = Sublist::new();
        sl.insert(1, "foo.bar", None).unwrap();
        sl.insert(2, "foo.*", None).unwrap();
        sl.insert(3, "foo.>", None).unwrap();
        sl.insert(4, ">", None).unwrap();
        sl.insert(5, "foo.*.baz", None).unwrap();

        assert_eq!(sorted(sl.match_subject("foo.bar").psubs), vec![1, 2, 3, 4]);
        assert_eq!(sorted(sl.match_subject("foo.bar.baz").psubs), vec![3, 4, 5]);
        assert_eq!(sorted(sl.match_subject("foo").psubs), vec![4]);
        assert_eq!(sorted(sl.match_subject("other").psubs), vec![4]);
        assert_eq!(
            sorted(sl.match_subject("foo.bar.baz.qux").psubs),
            vec![3, 4]
        );
    }

    #[test]
    fn queue_group_is_merged_across_matching_filters() {
        let mut sl = Sublist::new();
        sl.insert(1, "foo.*", Some("workers")).unwrap();
        sl.insert(2, "foo.bar", Some("workers")).unwrap();
        sl.insert(3, "foo.bar", Some("other")).unwrap();
        sl.insert(4, "foo.bar", None).unwrap();
        let result = sl.match_subject("foo.bar");
        assert_eq!(result.psubs, vec![4]);
        let mut groups = queues(&result);
        groups.sort();
        assert_eq!(groups, vec![vec![1, 2], vec![3]]);
    }

    #[test]
    fn invalid_filters_are_rejected_and_removal_prunes() {
        let mut sl = Sublist::new();
        assert!(sl.insert(1, "foo..bar", None).is_err());
        assert!(sl.insert(1, "foo.>.bar", None).is_err());
        assert!(sl.insert(1, "", None).is_err());
        sl.insert(7, "a.*.>", Some("q")).unwrap();
        assert_eq!(queues(&sl.match_subject("a.x.y")), vec![vec![7]]);
        sl.remove(7, "a.*.>", Some("q"));
        assert!(sl.match_subject("a.x.y").is_empty());
        // Duplicate removal must be harmless.
        sl.remove(7, "a.*.>", Some("q"));
    }

    #[test]
    fn invalid_publication_has_no_matches() {
        let mut sl = Sublist::new();
        sl.insert(1, ">", None).unwrap();
        assert!(sl.match_subject("").is_empty());
        assert!(sl.match_subject("foo..bar").is_empty());
        assert!(sl.match_subject(".foo").is_empty());
        assert!(sl.match_subject("foo.").is_empty());
    }
}
