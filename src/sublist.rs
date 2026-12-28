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
    /// Literal subjects whose match result is cached, mirroring the
    /// account sublist front cache in nats-server v2.15.4.
    cache: HashMap<String, MatchResult>,
    count: u32,
    inserts: u64,
    removes: u64,
    matches: u64,
    cache_hits: u64,
    genid: u64,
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
    pub fn is_empty(&self) -> bool {
        self.psubs.is_empty() && self.qsubs.is_empty()
    }

    /// Fanout as counted by `SublistResult` in nats-server's `Sublist.Stats`:
    /// one entry per plain subscription plus one entry per matching queue
    /// group (not per queue member).
    fn fanout(&self) -> usize {
        self.psubs.len() + self.qsubs.len()
    }
}

/// Point-in-time view of `Sublist.Stats()` from nats-server v2.15.4.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SublistStats {
    pub num_subscriptions: u32,
    pub num_cache: u32,
    pub num_inserts: u64,
    pub num_removes: u64,
    pub num_matches: u64,
    pub cache_hit_rate: f64,
    pub max_fanout: u32,
    pub avg_fanout: f64,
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

    /// Account for subscriptions installed before this Rust sublist existed
    /// (the four service-import subscriptions of the default `$G` account).
    /// This mirrors the inserts/count/genid observed on the upstream account
    /// sublist at server startup, without adding deliverable client entries.
    pub fn seed_virtual_subscriptions(&mut self, count: u32) {
        self.count = self.count.saturating_add(count);
        self.inserts = self.inserts.saturating_add(u64::from(count));
        self.genid = self.genid.wrapping_add(u64::from(count));
    }

    /// Current sublist generation. Mirrors upstream `genid`, which changes on
    /// every insert and on a single or batch removal; clients compare it to
    /// their local L1 result map before reusing cached subjects.
    pub fn generation(&self) -> u64 {
        self.genid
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
        self.count = self.count.saturating_add(1);
        self.inserts = self.inserts.saturating_add(1);
        self.refresh_cache_after_insert(subject);
        self.genid = self.genid.wrapping_add(1);
        Ok(())
    }

    /// Upstream `addToCache`: inserting a subscription updates existing cached
    /// results whose literal key is covered by the new filter. Recomputing the
    /// cached result from the trie is equivalent to the incremental append in
    /// Go and keeps queue-group fanout exact.
    fn refresh_cache_after_insert(&mut self, subject: &str) {
        if self.cache.is_empty() {
            return;
        }
        if subject_is_literal(subject) {
            if self.cache.contains_key(subject) {
                if let Some(result) = self.compute_match(subject) {
                    self.cache.insert(subject.to_owned(), result);
                }
            }
            return;
        }
        let keys: Vec<String> = self
            .cache
            .keys()
            .filter(|key| literal_matches_filter(key, subject))
            .cloned()
            .collect();
        for key in keys {
            if let Some(result) = self.compute_match(&key) {
                self.cache.insert(key, result);
            }
        }
    }

    /// Remove a subscription by its identity, pruning empty trie nodes.
    /// Returns whether a subscription was actually removed, so counters only
    /// advance on a successful upstream `Sublist.Remove`.
    pub fn remove(&mut self, id: u64, subject: &str, queue: Option<&str>) -> bool {
        if !is_valid_subject(subject) {
            return false;
        }
        let tokens = tokenize(subject);
        let (changed, _) = Self::remove_at(&mut self.root, &tokens, id, queue);
        if changed {
            self.count = self.count.saturating_sub(1);
            self.removes = self.removes.saturating_add(1);
            self.remove_from_cache(subject);
            self.genid = self.genid.wrapping_add(1);
        }
        changed
    }

    /// Upstream `RemoveBatch` (client disconnect / account-subscription reset):
    /// all listed subscriptions are removed, the whole front cache becomes
    /// empty, and the generation advances once when the batch is non-empty.
    pub fn remove_batch(&mut self, entries: &[(u64, String, Option<String>)]) {
        if entries.is_empty() {
            return;
        }
        for (id, subject, queue) in entries {
            if !is_valid_subject(subject) {
                continue;
            }
            let tokens = tokenize(subject);
            let (changed, _) = Self::remove_at(&mut self.root, &tokens, *id, queue.as_deref());
            if changed {
                self.count = self.count.saturating_sub(1);
                self.removes = self.removes.saturating_add(1);
            }
        }
        self.cache.clear();
        self.genid = self.genid.wrapping_add(1);
    }

    /// Upstream `removeFromCache`: literal removals invalidate that exact
    /// cache key, wildcard removals invalidate every cached literal key the
    /// removed filter covered.
    fn remove_from_cache(&mut self, subject: &str) {
        if self.cache.is_empty() {
            return;
        }
        if subject_is_literal(subject) {
            self.cache.remove(subject);
            return;
        }
        let keys: Vec<String> = self
            .cache
            .keys()
            .filter(|key| literal_matches_filter(key, subject))
            .cloned()
            .collect();
        for key in keys {
            self.cache.remove(&key);
        }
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

    fn compute_match(&self, subject: &str) -> Option<MatchResult> {
        let tokens = tokenize(subject);
        if tokens.iter().any(|token| token.is_empty()) {
            return None;
        }
        let mut collector = Collector::default();
        Self::collect(&self.root, &tokens, 0, &mut collector);
        Some(collector.finish())
    }

    /// Match a publication subject. Empty tokens yield no matches and are not
    /// cached, as in upstream's fast token scan. Every invocation increments
    /// `matcher.matches`, including invalid subjects and cached lookups; a
    /// cached literal lookup increments `cache_hits` and returns the cached
    /// result. Valid misses are stored even when the result is empty.
    pub fn match_subject(&mut self, subject: &str) -> MatchResult {
        self.matches = self.matches.saturating_add(1);
        if let Some(cached) = self.cache.get(subject) {
            self.cache_hits = self.cache_hits.saturating_add(1);
            return cached.clone();
        }
        let Some(result) = self.compute_match(subject) else {
            return MatchResult::default();
        };
        self.cache.insert(subject.to_owned(), result.clone());
        result
    }

    /// Return an already cached result without touching match/hit counters.
    /// This is the client-local L1 cache path (`c.in.results`) in upstream
    /// `processInboundClientMsg`, which bypasses `Account.sl.Match` entirely.
    pub fn cached_result(&self, subject: &str) -> Option<MatchResult> {
        self.cache.get(subject).cloned()
    }

    /// Pure trie preview used for stall planning. It does not change match,
    /// cache-hit, genid or cache state and mirrors the result that
    /// `match_subject` would compute for the same trie.
    pub fn preview_match(&self, subject: &str) -> MatchResult {
        self.compute_match(subject).unwrap_or_default()
    }

    /// Upstream `Sublist.Stats`: counters plus cache fanout statistics
    /// computed over the currently cached result sets.
    pub fn stats(&self) -> SublistStats {
        let num_cache = self.cache.len() as u32;
        let mut tot: u64 = 0;
        let mut max: u32 = 0;
        for (key, cached) in &self.cache {
            let _ = key;
            let fanout = u32::try_from(cached.fanout()).unwrap_or(u32::MAX);
            tot = tot.saturating_add(u64::from(fanout));
            max = max.max(fanout);
        }
        let cache_hit_rate = if self.matches > 0 {
            self.cache_hits as f64 / self.matches as f64
        } else {
            0.0
        };
        let avg_fanout = if tot > 0 {
            tot as f64 / num_cache as f64
        } else {
            0.0
        };
        SublistStats {
            num_subscriptions: self.count,
            num_cache,
            num_inserts: self.inserts,
            num_removes: self.removes,
            num_matches: self.matches,
            cache_hit_rate,
            max_fanout: max,
            avg_fanout,
        }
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

/// Upstream `subjectIsLiteral`: a subject is literal when it has no standalone
/// `*` or `>` wildcard token.
fn subject_is_literal(subject: &str) -> bool {
    tokenize(subject)
        .iter()
        .all(|token| *token != "*" && *token != ">")
}

/// Upstream `matchLiteral(literal, subject)`: whether a literal (cached
/// publication) key is covered by a possibly wildcard filter subject.
fn literal_matches_filter(literal: &str, filter: &str) -> bool {
    let literal_tokens = tokenize(literal);
    let filter_tokens = tokenize(filter);
    let mut li = 0usize;
    for (index, token) in filter_tokens.iter().enumerate() {
        if *token == ">" {
            return index + 1 == filter_tokens.len() && li < literal_tokens.len();
        }
        let Some(value) = literal_tokens.get(li) else {
            return false;
        };
        if *token != "*" && *token != *value {
            return false;
        }
        li += 1;
    }
    li == literal_tokens.len()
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

    #[test]
    fn stats_follow_upstream_cache_insert_remove_accounting() {
        let mut sl = Sublist::new();
        sl.seed_virtual_subscriptions(4);
        let seeded = sl.stats();
        assert_eq!(seeded.num_subscriptions, 4);
        assert_eq!(seeded.num_inserts, 4);
        assert_eq!(seeded.num_matches, 0);

        sl.insert(1, "foo", None).unwrap();
        let before_preview = sl.stats();
        let generation_before = sl.generation();
        assert_eq!(sl.preview_match("foo").psubs, vec![1]);
        assert_eq!(sl.stats(), before_preview);
        assert_eq!(sl.generation(), generation_before);
        assert!(sl.cached_result("foo").is_none());
        sl.match_subject("foo");
        let first = sl.stats();
        assert_eq!((first.num_subscriptions, first.num_inserts), (5, 5));
        assert_eq!((first.num_cache, first.num_matches), (1, 1));
        assert_eq!((first.max_fanout, first.avg_fanout), (1, 1.0));
        assert_eq!(first.cache_hit_rate, 0.0);

        sl.match_subject("foo");
        let hit = sl.stats();
        assert_eq!((hit.num_matches, hit.num_cache), (2, 1));
        assert_eq!(hit.cache_hit_rate, 0.5);

        // A literal insert updates an existing cached result for that subject.
        sl.insert(2, "foo", None).unwrap();
        let inserted = sl.stats();
        assert_eq!((inserted.max_fanout, inserted.avg_fanout), (2, 2.0));
        assert_eq!(inserted.num_matches, 2);
        sl.match_subject("foo");

        sl.insert(3, "bar.*", Some("workers")).unwrap();
        sl.match_subject("bar.baz");
        sl.match_subject("bar.qux");
        let wildcard = sl.stats();
        assert_eq!((wildcard.num_cache, wildcard.num_matches), (3, 5));
        assert_eq!((wildcard.max_fanout, wildcard.avg_fanout), (2, 4.0 / 3.0));
        assert_eq!(wildcard.avg_fanout, 4.0 / 3.0);
        assert_eq!(wildcard.cache_hit_rate, 0.4);

        // Literal removal drops exactly that cache key; the wildcard keys stay.
        assert!(sl.remove(1, "foo", None));
        let removed_literal = sl.stats();
        assert_eq!(removed_literal.num_cache, 2);
        assert_eq!(removed_literal.num_subscriptions, 6);
        assert_eq!(removed_literal.num_removes, 1);
        assert_eq!(
            (removed_literal.max_fanout, removed_literal.avg_fanout),
            (1, 1.0)
        );

        // Removing a wildcard filter drops every cached literal it covered.
        assert!(sl.remove(3, "bar.*", Some("workers")));
        let removed_wildcard = sl.stats();
        assert_eq!(removed_wildcard.num_cache, 0);
        assert_eq!(
            (removed_wildcard.max_fanout, removed_wildcard.avg_fanout),
            (0, 0.0)
        );
        assert_eq!(removed_wildcard.num_matches, 5);
        assert_eq!(removed_wildcard.cache_hit_rate, 0.4);
    }

    #[test]
    fn stats_remove_batch_clears_all_cache_and_invalidates_generation_once() {
        let mut sl = Sublist::new();
        sl.seed_virtual_subscriptions(4);
        sl.insert(1, "foo", None).unwrap();
        sl.insert(2, "bar.*", Some("q")).unwrap();
        sl.match_subject("foo");
        sl.match_subject("bar.baz");
        sl.match_subject("bar.baz");
        let genid = sl.generation();
        sl.remove_batch(&[
            (1, "foo".to_owned(), None),
            (2, "bar.*".to_owned(), Some("q".to_owned())),
        ]);
        let stats = sl.stats();
        assert_eq!(sl.generation(), genid.wrapping_add(1));
        assert_eq!(stats.num_subscriptions, 4);
        assert_eq!(stats.num_removes, 2);
        assert_eq!(stats.num_cache, 0);
        assert_eq!((stats.max_fanout, stats.avg_fanout), (0, 0.0));
        assert_eq!(stats.num_matches, 3);
        assert_eq!(stats.cache_hit_rate, 1.0 / 3.0);
        let empty_batch_generation = sl.generation();
        sl.remove_batch(&[]);
        assert_eq!(sl.generation(), empty_batch_generation);
    }

    #[test]
    fn literal_cache_matching_rules_cover_star_and_full_wildcards() {
        assert!(literal_matches_filter("foo.a.b", "foo.*.*"));
        assert!(!literal_matches_filter("foo", "foo.>"));
        assert!(literal_matches_filter("foo.a.b", "foo.>"));
        assert!(literal_matches_filter("anything.at.all", ">"));
        assert!(!literal_matches_filter("foo.a", "foo.b"));
        assert!(!literal_matches_filter("foo.a.b", "foo.*"));
        assert!(subject_is_literal("foo.f*o"));
        assert!(!subject_is_literal("foo.*"));
        assert!(!subject_is_literal("foo.>"));
    }
}
