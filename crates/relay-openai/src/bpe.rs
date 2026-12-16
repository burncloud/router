//! Each surviving part is identified by its byte offset. The priority queue
//! orders adjacent pairs by rank, then by leftmost occurrence. Updates touch
//! only the two neighboring pairs, including on long repetitive input.
//! `o200k_base` ordinary text. The seven alternatives in the published pattern are
//! matched in order, without a regex engine or treating user text as special IDs.
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap},
    sync::LazyLock,
};
use unicode_properties::{GeneralCategory as Cat, UnicodeGeneralCategory};

type Ranks = HashMap<&'static [u8], u32>;
static RANKS: LazyLock<Ranks> = LazyLock::new(|| {
    let mut ranks = HashMap::with_capacity(199_998);
    let mut data = include_bytes!(concat!(env!("OUT_DIR"), "/o200k_base.bin")).as_slice();
    for rank in 0..199_998 {
        let (bytes, rest) = data[1..].split_at(usize::from(data[0]));
        ranks.insert(bytes, rank);
        data = rest;
    }
    ranks
});

fn category(c: char) -> Cat {
    match u32::from(c) {
        0x295 => Cat::LowercaseLetter,
        0x558
        | 0x58b..=0x58c
        | 0x5c8..=0x5c9
        | 0x88f
        | 0xb53..=0xb54
        | 0xc5c
        | 0xcdc
        | 0x1acf..=0x1af0
        | 0x208f
        | 0x209d..=0x209f
        | 0xa7ce..=0xa7cf
        | 0xa7d2
        | 0xa7d4
        | 0xa7dd
        | 0xa7e2
        | 0xa7f1
        | 0xab6c..=0xab6d
        | 0x107bb..=0x107bf
        | 0x10940..=0x10959
        | 0x10ec5..=0x10ec7
        | 0x10ecb..=0x10ecf
        | 0x10ed9..=0x10eee
        | 0x10ef0..=0x10efb
        | 0x11b0a
        | 0x11b60..=0x11b67
        | 0x11db0..=0x11ddb
        | 0x11de0..=0x11de9
        | 0x11df0..=0x11df1
        | 0x1246f
        | 0x12475..=0x1247f
        | 0x12550..=0x12686
        | 0x16ea0..=0x16eb8
        | 0x16ebb..=0x16ed3
        | 0x16ff2..=0x16ff6
        | 0x187f8..=0x187ff
        | 0x18cd6..=0x18cda
        | 0x18d09..=0x18d20
        | 0x18d80..=0x18df2
        | 0x18e00..=0x19191
        | 0x191a0..=0x191d2
        | 0x1b123..=0x1b128
        | 0x1b168
        | 0x1d127..=0x1d128
        | 0x1d250..=0x1d252
        | 0x1d25b..=0x1d25c
        | 0x1d25f
        | 0x1d280..=0x1d281
        | 0x1d6a6
        | 0x1df1f..=0x1df24
        | 0x1df2b..=0x1df81
        | 0x1df90..=0x1df96
        | 0x1dfcd..=0x1dfff
        | 0x1e6c0..=0x1e6de
        | 0x1e6e0..=0x1e6f5
        | 0x1e6fe..=0x1e6ff
        | 0x2b73a..=0x2b73f
        | 0x2b81e
        | 0x2cea2..=0x2cead
        | 0x323b0..=0x33479
        | 0x3d000..=0x3fc3f => Cat::Unassigned,
        _ => c.general_category(),
    }
}

fn number(c: char) -> bool {
    matches!(
        category(c),
        Cat::DecimalNumber | Cat::LetterNumber | Cat::OtherNumber
    )
}

fn letter_or_number(c: char) -> bool {
    matches!(
        category(c),
        Cat::LowercaseLetter
            | Cat::UppercaseLetter
            | Cat::TitlecaseLetter
            | Cat::ModifierLetter
            | Cat::OtherLetter
            | Cat::DecimalNumber
            | Cat::LetterNumber
            | Cat::OtherNumber
    )
}

fn upper(c: char) -> bool {
    matches!(
        category(c),
        Cat::UppercaseLetter
            | Cat::TitlecaseLetter
            | Cat::ModifierLetter
            | Cat::OtherLetter
            | Cat::NonspacingMark
            | Cat::SpacingMark
            | Cat::EnclosingMark
    )
}

fn lower(c: char) -> bool {
    matches!(
        category(c),
        Cat::LowercaseLetter
            | Cat::ModifierLetter
            | Cat::OtherLetter
            | Cat::NonspacingMark
            | Cat::SpacingMark
            | Cat::EnclosingMark
    )
}

fn span(text: &str, predicate: impl Fn(char) -> bool) -> usize {
    text.len() - text.trim_start_matches(predicate).len()
}

fn word(text: &str) -> Option<usize> {
    let first = text.chars().next()?;
    let prefix = if !matches!(first, '\r' | '\n') && !letter_or_number(first) {
        first.len_utf8()
    } else {
        0
    };
    let mut end = prefix;
    let mut overlap = None;
    for c in text[prefix..].chars().take_while(|&c| upper(c)) {
        end += c.len_utf8();
        if lower(c) {
            overlap = Some(end);
        }
    }
    let suffix = span(&text[end..], lower);
    if suffix > 0 {
        end += suffix;
    } else if let Some(pos) = overlap {
        end = pos;
    } else if prefix != 0 && lower(first) {
        end = prefix;
    } else if end == prefix {
        return None;
    }
    let rest = &text[end..];
    if rest.starts_with("'ſ") {
        return Some(end + "'ſ".len());
    }
    for contraction in ["'s", "'t", "'re", "'ve", "'m", "'ll", "'d"] {
        if rest
            .get(..contraction.len())
            .is_some_and(|s| s.eq_ignore_ascii_case(contraction))
        {
            return Some(end + contraction.len());
        }
    }
    Some(end)
}

fn piece_len(text: &str) -> Option<usize> {
    if let Some(n) = word(text) {
        return Some(n);
    }
    let digits: usize = text
        .chars()
        .take(3)
        .take_while(|&c| number(c))
        .map(char::len_utf8)
        .sum();
    if digits != 0 {
        return Some(digits);
    }

    let space = usize::from(text.starts_with(' '));
    let symbols = span(&text[space..], |c| {
        !c.is_whitespace() && !letter_or_number(c)
    });
    if symbols != 0 {
        let end = space + symbols;
        return Some(end + span(&text[end..], |c| matches!(c, '\r' | '\n' | '/')));
    }
    let ws = span(text, char::is_whitespace);
    if let Some(pos) = text[..ws].rfind(['\r', '\n']) {
        return Some(pos + 1);
    }
    let last = text[..ws].chars().next_back()?.len_utf8();
    Some(if ws > last && ws < text.len() {
        ws - last
    } else {
        ws
    })
}

type Pairs = BinaryHeap<Reverse<(u32, usize, usize)>>;

fn enqueue(bytes: &[u8], next: &[usize], start: usize, heap: &mut Pairs) {
    let mid = next[start];
    if mid < bytes.len() {
        let end = next[mid];
        if let Some(&rank) = RANKS.get(&bytes[start..end]) {
            heap.push(Reverse((rank, start, end)));
        }
    }
}

fn merges(bytes: &[u8]) -> usize {
    if RANKS.contains_key(bytes) {
        return 1;
    }
    let n = bytes.len();
    let mut prev: Vec<_> = (0..n).map(|i| i.checked_sub(1)).collect();
    let mut next: Vec<usize> = (1..=n).collect();
    let mut heap = Pairs::new();
    for start in 0..n {
        enqueue(bytes, &next, start, &mut heap);
    }
    let mut count = n;
    while let Some(Reverse((_, start, end))) = heap.pop() {
        let mid = next[start];
        if mid == n || next[mid] != end {
            continue;
        }
        next[start] = end;
        next[mid] = n;
        if end < n {
            prev[end] = Some(start);
            enqueue(bytes, &next, start, &mut heap);
        }
        if let Some(left) = prev[start] {
            enqueue(bytes, &next, left, &mut heap);
        }
        count -= 1;
    }
    count
}

pub(crate) fn count(mut text: &str) -> Option<u64> {
    let mut total = 0_u64;
    while !text.is_empty() {
        let len = piece_len(text)?;
        if len == 0 || len > 65_536 {
            return None;
        }
        let (piece, rest) = text.split_at_checked(len)?;
        total = total.checked_add(u64::try_from(merges(piece.as_bytes())).ok()?)?;
        text = rest;
    }
    Some(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_tiktoken_scalar_classes() {
        use sha2::{Digest, Sha256};
        let mut flags = vec![0_u8; 0x11_0000];
        for c in char::MIN..=char::MAX {
            flags[c as usize] = u8::from(upper(c))
                | (u8::from(lower(c)) << 1)
                | (u8::from(letter_or_number(c)) << 2)
                | (u8::from(number(c)) << 3)
                | (u8::from(c.is_whitespace()) << 4)
                | (u8::from(matches!(c, 's' | 'S' | 'ſ')) << 5);
        }
        assert_eq!(
            Sha256::digest(flags).as_slice(),
            &[
                216, 234, 223, 208, 214, 142, 169, 225, 24, 69, 146, 69, 11, 72, 105, 134, 160,
                216, 240, 243, 213, 81, 63, 232, 43, 104, 247, 253, 167, 50, 82, 223
            ]
        );
    }

    #[test]
    fn matches_tiktoken_ordinary_vectors() {
        assert_eq!(RANKS.len(), 199_998);
        for (text, n) in [
            ("", 0),
            ("Hello world", 2),
            ("Hi 你好", 3),
            ("I'm just testing 12345.678\r\n你好世界", 11),
            ("👋🏼 123", 5),
            ("你好，世界！", 4),
            ("2 + 2 = 4", 7),
            ("お誕生日おめでとう", 8),
            ("antidisestablishmentarianism", 6),
            (" <|endoftext|>", 7),
        ] {
            assert_eq!(count(text), Some(n), "{text}");
        }
        for (text, n) in [
            ("\u{10ecf}/x", 6),
            ("\u{12478}/x", 5),
            ("\u{125b5}\n//", 5),
            ("\u{18f64}\r/'", 7),
            ("\u{1e6d9}\"x", 6),
        ] {
            assert_eq!(count(text), Some(n), "{text:?}");
        }
        assert_eq!(count(&"a".repeat(6000)), Some(750));
        assert_eq!(count(&"a".repeat(65_537)), None);
    }
}

#[cfg(test)]
mod boundaries {
    use super::{count, merges, piece_len, word, RANKS};

    #[test]
    fn cuts_marks_contractions_and_whitespace_at_utf8_boundaries() {
        for (text, first) in [
            ("\u{301}?", "\u{301}"),
            ("it'ſ now", "it'ſ"),
            (" \t\u{2003}a", " \t"),
            (" \t\u{2003}", " \t\u{2003}"),
            ("\t3", "\t"),
        ] {
            assert_eq!(piece_len(text), Some(first.len()), "{text:?}");
        }
        assert_eq!(word("\u{301}B"), Some("\u{301}".len()));
        assert_eq!(word("!"), None);
    }

    #[test]
    fn accepts_every_byte_and_the_last_permitted_piece_length() {
        for byte in 0..=u8::MAX {
            assert!(RANKS.contains_key(&[byte][..]));
            assert_eq!(merges(&[byte]), 1);
        }
        assert_eq!(count(&"a".repeat(65_536)), Some(8192));
        assert_eq!(count(&"a".repeat(65_537)), None);
    }
}
