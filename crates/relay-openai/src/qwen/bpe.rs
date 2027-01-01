//! Independent, bounded byte-pair encoding for the pinned text-only Qwen pilot.
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use unicode_normalization::UnicodeNormalization;
use unicode_properties::{GeneralCategory as Cat, UnicodeGeneralCategory};

pub(super) const PIN: [u8; 32] = [
    174, 177, 51, 7, 167, 26, 205, 143, 232, 24, 97, 217, 74, 213, 74, 182, 137, 223, 119, 51, 24,
    128, 158, 237, 60, 190, 121, 75, 68, 146, 218, 228,
];
#[derive(Deserialize)]
struct Artifact {
    model: Model,
    added_tokens: Vec<Extra>,
}
#[derive(Deserialize)]
struct Model {
    vocab: HashMap<String, u32>,
    merges: Vec<[String; 2]>,
}
#[derive(Deserialize)]
struct Extra {
    content: String,
    id: u32,
}

pub(super) struct Encoder {
    bytes: [u32; 256],
    rules: HashMap<(u32, u32), (usize, u32)>,
    reserved: HashMap<String, u32>,
}
fn letter(c: char) -> bool {
    matches!(
        c.general_category(),
        Cat::LowercaseLetter
            | Cat::UppercaseLetter
            | Cat::TitlecaseLetter
            | Cat::ModifierLetter
            | Cat::OtherLetter
    )
}
fn number(c: char) -> bool {
    matches!(
        c.general_category(),
        Cat::DecimalNumber | Cat::LetterNumber | Cat::OtherNumber
    )
}
fn line(c: char) -> bool {
    matches!(c, '\r' | '\n')
}
fn span(s: &str, check: impl Fn(char) -> bool) -> usize {
    s.len() - s.trim_start_matches(check).len()
}
fn prefix(s: &str) -> Option<usize> {
    let c = s.chars().next()?;
    if let Some(tail) = s.strip_prefix('\'') {
        for part in ["s", "t", "re", "ve", "m", "ll", "d"] {
            if tail
                .get(..part.len())
                .is_some_and(|v| v.eq_ignore_ascii_case(part))
            {
                return Some(part.len() + 1);
            }
        }
    }
    if number(c) {
        return Some(c.len_utf8());
    }
    let skip = if line(c) || letter(c) {
        0
    } else {
        c.len_utf8()
    };
    let n = span(&s[skip..], letter);
    if n > 0 {
        return Some(skip + n);
    }
    let sp = usize::from(c == ' ');
    let k = span(&s[sp..], |v| !v.is_whitespace() && !letter(v) && !number(v));
    if k > 0 {
        return Some(sp + k + span(&s[sp + k..], line));
    }
    let white = span(s, char::is_whitespace);
    if let Some(pos) = s[..white].rfind(line) {
        return Some(pos + 1);
    }
    if white < s.len() {
        let (last, _) = s[..white].char_indices().next_back()?;
        if last > 0 {
            return Some(last);
        }
    }
    Some(white)
}
pub(super) fn byte_symbol(byte: u8) -> Option<char> {
    let direct = |b| matches!(b,33..=126|161..=172|174..=255);
    if direct(byte) {
        return Some(char::from(byte));
    }
    char::from_u32(256 + u32::try_from((0..byte).filter(|b| !direct(*b)).count()).ok()?)
}
impl Encoder {
    pub(super) fn load(data: &[u8], size: usize, pin: [u8; 32]) -> Option<Self> {
        if data.len() != size || Sha256::digest(data).as_slice() != pin {
            return None;
        }
        let Artifact {
            model: Model { vocab, merges },
            added_tokens,
        } = serde_json::from_slice(data).ok()?;
        let mut bytes = [0; 256];
        for b in 0..=255u8 {
            bytes[usize::from(b)] = *vocab.get(&byte_symbol(b)?.to_string())?;
        }
        let mut rules = HashMap::with_capacity(merges.len());
        for (rank, [left, right]) in merges.into_iter().enumerate() {
            let pair = (*vocab.get(&left)?, *vocab.get(&right)?);
            let next = *vocab.get(&(left + &right))?;
            if rules.insert(pair, (rank, next)).is_some() {
                return None;
            }
        }
        Some(Self {
            bytes,
            rules,
            reserved: added_tokens
                .into_iter()
                .map(|x| (x.content, x.id))
                .collect(),
        })
    }
    fn piece(&self, bytes: &[u8], ids: &mut Vec<u32>) -> Option<()> {
        if bytes.len() > 1024 {
            return None;
        }
        let mut chain: Vec<_> = bytes.iter().map(|b| self.bytes[usize::from(*b)]).collect();
        while let Some((_, index, next)) = chain
            .windows(2)
            .enumerate()
            .filter_map(|(i, p)| {
                let &(rank, token) = self.rules.get(&(p[0], p[1]))?;
                Some((rank, i, token))
            })
            .min()
        {
            chain[index] = next;
            chain.remove(index + 1);
        }
        ids.extend(chain);
        Some(())
    }
    pub(super) fn ordinary(&self, text: &str, ids: &mut Vec<u32>) -> Option<()> {
        if text.len() > 16_384 || self.reserved.keys().any(|r| text.contains(r)) {
            return None;
        }
        let norm: String = text.nfc().collect();
        let mut remaining = norm.as_str();
        while !remaining.is_empty() {
            let len = std::num::NonZeroUsize::new(prefix(remaining)?)?.get();
            self.piece(&remaining.as_bytes()[..len], ids)?;
            remaining = &remaining[len..];
        }
        Some(())
    }
    pub(super) fn marker(&self, name: &str, ids: &mut Vec<u32>) -> Option<()> {
        ids.push(*self.reserved.get(name)?);
        Some(())
    }
}

#[cfg(test)]
pub(super) fn fixture() -> Encoder {
    Encoder {
        bytes: std::array::from_fn(|i| u32::try_from(i).unwrap()),
        rules: HashMap::from([((97, 98), (0, 256))]),
        reserved: HashMap::from([
            ("<|im_start|>".into(), 257),
            ("<|im_end|>".into(), 258),
            ("<think>".into(), 259),
            ("</think>".into(), 260),
        ]),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn boundaries() {
        for (s, x) in [
            ("abc123", "abc"),
            ("  abc", " "),
            (" 🐉!\r\nx", " 🐉!\r\n"),
            ("  \n  b", "  \n"),
            (" 中文。", " 中文"),
            ("3.14", "3"),
            ("'Re x", "'Re"),
            ("x y", "x"),
            (" \t", " \t"),
            ("。中", "。中"),
            ("éé2", "éé"),
        ] {
            assert_eq!(prefix(s), Some(x.len()));
        }
        assert_eq!(prefix(""), None);
    }
    #[test]
    fn leftmost_rank_and_special_handling() {
        let e = Encoder {
            bytes: [1; 256],
            reserved: HashMap::from([("<think>".into(), 42)]),
            rules: HashMap::from([((1, 1), (0, 2)), ((1, 2), (1, 3)), ((2, 2), (2, 4))]),
        };
        let mut ids = vec![];
        e.ordinary("aaa", &mut ids).unwrap();
        assert_eq!(ids, [2, 1]);
        ids.clear();
        e.ordinary("aaaa", &mut ids).unwrap();
        assert_eq!(ids, [4]);
        assert!(e.ordinary("abc<think>", &mut ids).is_none());
        assert!(e.piece(&[3; 1025], &mut ids).is_none());
        assert!(Encoder::load(&[0; 30], 11_422_654, PIN).is_none());
    }

    #[test]
    fn all_bytes_and_span_limits() {
        let map: Vec<_> = (0..=255).map(|x| byte_symbol(x).unwrap()).collect();
        let direct = (33u8..=126).chain(161..=172).chain(174..=255);
        let mut symbols = (256..).map(|n| char::from_u32(n).unwrap());
        for (b, symbol) in (0..=255u8).zip(map) {
            let expected = if direct.clone().any(|x| x == b) {
                char::from(b)
            } else {
                symbols.next().unwrap()
            };
            assert_eq!(symbol, expected);
        }
        let e = fixture();
        let mut ids = vec![];
        e.piece(&[12; 1024], &mut ids).unwrap();
        assert_eq!(ids, vec![12; 1024]);
        ids.clear();
        e.ordinary(&"a ".repeat(8192), &mut ids).unwrap();
        assert_eq!(ids.len(), 16384);
        assert!(e.ordinary(&"a ".repeat(8193), &mut ids).is_none());
        assert!(Encoder::load(&vec![0; 11_422_654], 11_422_654, PIN).is_none());
    }
    #[test]
    fn contractions_and_separators() {
        for (s, x) in [
            ("'M!", "'M"),
            ("'ll!", "'ll"),
            ("'S!", "'S"),
            ("'Ve!", "'Ve"),
            ("'D!", "'D"),
            ("'T!", "'T"),
            ("'x!", "'x"),
            ("\nx", "\n"),
            ("\rx", "\r"),
            ("\t$", "\t"),
            ("  $", " "),
            ("é3", "é"),
            ("   1", "  "),
            ("1２", "1"),
            ("Ⅳx", "Ⅳ"),
            ("a-b", "a"),
            ("--#xy", "--#"),
            ("𠀀🦌", "𠀀"),
            (" 💚?\nx", " 💚?\n"),
            (" .2", " ."),
            ("!\n1", "!\n"),
            ("　字", "　字"),
        ] {
            assert_eq!(prefix(s), Some(x.len()), "{s:?}");
        }
    }
}
