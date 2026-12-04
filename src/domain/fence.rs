//! Fence epochs, store revisions and prefix bounds. Pure values, no I/O.

/// The term of one writer. A lease hands each new leader a higher epoch.
///
/// A store keeps one fence. Opening a store with an epoch raises the fence to
/// that epoch, and every later write from a handle with a lower epoch is
/// refused. Epoch 0 means "never fenced": a local store that no leader has
/// ever raised accepts writes from handles opened with epoch 0.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct FenceEpoch(pub u64);

impl FenceEpoch {
    pub const UNFENCED: Self = Self(0);
}

/// A store-wide change counter. Every committed change to a stream's identity
/// or tail takes the next revision. Revisions may have gaps (a rolled-back
/// write), but a committed revision is never lower than one a reader has
/// already been told about.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Revision(pub u64);

/// The smallest string greater than every string that starts with `prefix`,
/// in code-point order (which is also UTF-8 byte order). `None` means there
/// is no upper bound: the prefix is empty or made only of `char::MAX`.
///
/// Example: `"nessa:"` gives `"nessa;"`, so a range scan
/// `name >= "nessa:" AND name < "nessa;"` reads exactly the prefixed names.
pub fn prefix_upper_bound(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        let mut next = last as u32 + 1;
        if (0xD800..=0xDFFF).contains(&next) {
            next = 0xE000;
        }
        if let Some(next) = char::from_u32(next) {
            chars.push(next);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn within(name: &str, prefix: &str) -> bool {
        name >= prefix && prefix_upper_bound(prefix).is_none_or(|upper| name < upper.as_str())
    }

    #[test]
    fn upper_bound_selects_exactly_the_prefixed_names() {
        assert_eq!(prefix_upper_bound("nessa:"), Some("nessa;".into()));
        assert_eq!(prefix_upper_bound(""), None);
        assert_eq!(prefix_upper_bound("\u{10FFFF}"), None);
        assert_eq!(prefix_upper_bound("a\u{10FFFF}"), Some("b".into()));
        assert_eq!(prefix_upper_bound("\u{D7FF}"), Some("\u{E000}".into()));
        let prefix = "nessa:commands:";
        for (name, expected) in [
            ("nessa:commands:", true),
            ("nessa:commands:abc", true),
            ("nessa:commands:\u{10FFFF}\u{10FFFF}", true),
            ("nessa:command", false),
            ("nessa:commands;", false),
            ("nessa:commandt", false),
            ("other", false),
        ] {
            assert_eq!(within(name, prefix), expected, "{name}");
        }
    }
}
