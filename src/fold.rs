//! Case folding for ILIKE.
//!
//! Postgres defines `text ILIKE pattern` as `lower(text) LIKE lower(pattern)`,
//! where `lower` depends on the collation. The index holds the original text, so
//! a search for a letter has to try every character whose lower case is that
//! letter. This table lists them. It is built by asking Postgres.

use pgrx::pg_sys;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

/// Another spelling of a lower case character.
#[derive(Clone, Debug, PartialEq)]
pub struct Variant {
    pub bytes: Vec<u8>,
    /// Matching it does not prove that ILIKE matches.
    pub loose: bool,
}

#[derive(Debug, Default)]
pub struct Fold {
    utf8: bool,
    /// Characters that `lower` changes, and what they turn into.
    lower: HashMap<char, char>,
    /// The reverse, without the character itself.
    variants: HashMap<char, Vec<Variant>>,
    /// Characters that cannot be searched for on their own. Patterns are split there.
    breaks: HashSet<char>,
}

impl Fold {
    /// From every character together with its lower case.
    fn new<'a>(utf8: bool, pairs: impl Iterator<Item = (char, &'a str)>) -> Self {
        let mut fold = Fold { utf8, ..Default::default() };
        for (c, lowered) in pairs {
            let mut to = lowered.chars();
            let Some(first) = to.next() else { continue };
            // One character can become several, as in Lithuanian. Matching the
            // first is enough to find the row, provided no search needs the rest.
            let expands = to.clone().next().is_some();
            fold.breaks.extend(to);
            if first != c {
                fold.add(c, first, expands || !first.is_ascii());
            }
            // Turkish: the dotless i also depends on the characters around it.
            if c == 'I' && first != 'i' {
                fold.breaks.extend(['i', 'ı']);
            }
        }
        // The lower case of a sigma depends on its position in the word.
        if fold.lower.get(&'Σ') == Some(&'σ') {
            fold.add('ς', 'σ', true);
        }
        fold
    }

    fn add(&mut self, from: char, to: char, loose: bool) {
        self.lower.insert(from, to);
        self.variants.entry(to).or_default().push(Variant { bytes: from.to_string().into_bytes(), loose });
    }

    /// Bytes in the character that starts with `first`.
    pub fn char_len(&self, first: u8) -> usize {
        match first {
            0xf0.. if self.utf8 => 4,
            0xe0.. if self.utf8 => 3,
            0xc0.. if self.utf8 => 2,
            _ => 1,
        }
    }

    /// The form of a (lower case) pattern character to search for, if any.
    pub fn searchable(&self, c: &[u8]) -> Option<char> {
        if !self.utf8 && !c.is_ascii() {
            return None;
        }
        let c = std::str::from_utf8(c).ok()?.chars().next()?;
        let c = if c == 'ς' { self.lower.get(&c).copied().unwrap_or(c) } else { c };
        (!self.breaks.contains(&c)).then_some(c)
    }

    pub fn variants(&self, c: char) -> &[Variant] {
        self.variants.get(&c).map_or(&[], |v| v)
    }

    /// Folds a text the way [`Fold::searchable`] folds patterns.
    pub fn apply(&self, text: &[u8]) -> Vec<u8> {
        let one = |c: char| self.lower.get(&c).copied().unwrap_or(c);
        let mut out = Vec::with_capacity(text.len() + 4);
        if self.utf8 {
            for chunk in text.utf8_chunks() {
                for c in chunk.valid().chars() {
                    out.extend_from_slice(one(c).encode_utf8(&mut [0; 4]).as_bytes());
                }
                out.extend_from_slice(chunk.invalid());
            }
        } else {
            out.extend(text.iter().map(|&b| if b.is_ascii() { one(b as char) as u8 } else { b }));
        }
        out
    }

    /// The table for a collation. Built on first use in each session.
    pub unsafe fn for_collation(collation: pg_sys::Oid) -> Rc<Self> {
        thread_local! {
            static CACHE: RefCell<HashMap<pg_sys::Oid, Rc<Fold>>> = RefCell::default();
        }
        if let Some(fold) = CACHE.with_borrow(|c| c.get(&collation).cloned()) {
            return fold;
        }
        let fold = Rc::new(unsafe { Self::ask_postgres(collation) });
        CACHE.with_borrow_mut(|c| c.insert(collation, fold.clone()));
        fold
    }

    unsafe fn ask_postgres(collation: pg_sys::Oid) -> Self {
        unsafe {
            if pg_sys::GetDatabaseEncoding() == pg_sys::pg_enc::PG_UTF8 as i32 {
                // Everything that could have case: not CJK, Hangul or private use.
                let chars = (1..0x3400).chain(0xa000..0xac00).chain(0xf900..0xfffe).chain(0x1_0000..0x2_0000);
                let chars: Vec<char> = chars.filter_map(char::from_u32).filter(|&c| c != '\n').collect();
                let all: String = chars.iter().flat_map(|&c| [c, '\n']).collect();
                let lowered = lower(all.as_bytes(), collation);
                let lowered = String::from_utf8_lossy(&lowered);
                return Self::new(true, chars.iter().copied().zip(lowered.split('\n')));
            }
            // Other encodings: only search for ASCII, and only for the letters
            // that no other character turns into.
            let one = |b: u8| lower(&[b], collation).first().copied().unwrap_or(b);
            let ascii: Vec<_> = (1..128u8).map(|b| (b as char, (one(b) as char).to_string())).collect();
            let mut fold = Self::new(false, ascii.iter().map(|(c, l)| (*c, &l[..])));
            if pg_sys::pg_database_encoding_max_length() == 1 {
                fold.breaks.extend((128..=255u8).map(one).filter(u8::is_ascii).map(char::from));
            }
            fold
        }
    }
}

/// `lower(text)`, as ILIKE applies it.
pub unsafe fn lower(text: &[u8], collation: pg_sys::Oid) -> Vec<u8> {
    unsafe {
        let arg = pg_sys::cstring_to_text_with_len(text.as_ptr().cast(), text.len() as i32);
        let out = pg_sys::OidFunctionCall1Coll(pg_sys::Oid::from(870), collation, pg_sys::Datum::from(arg));
        let flat = pg_sys::pg_detoast_datum_packed(out.cast_mut_ptr());
        let bytes = pgrx::varlena_to_byte_slice(flat).to_vec();
        pg_sys::pfree(flat.cast());
        pg_sys::pfree(arg.cast());
        bytes
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;

    pub fn fold(pairs: &[(char, &str)]) -> Fold {
        Fold::new(true, pairs.iter().copied())
    }

    #[test]
    fn special_cases() {
        let f = fold(&[('A', "a"), ('I', "i"), ('İ', "i\u{307}"), ('K', "k"), ('K', "k"), ('Σ', "σ"), ('É', "é")]);
        assert_eq!(f.apply("AİKKΣςÉx".as_bytes()), "aikkσσéx".as_bytes());
        let loose = |c| f.variants(c).iter().map(|v| v.loose).collect::<Vec<_>>();
        assert_eq!((loose('k'), loose('i')), (vec![false, false], vec![false, true]));
        assert_eq!((f.searchable("ς".as_bytes()), f.searchable("\u{307}".as_bytes())), (Some('σ'), None));
        let turkish = fold(&[('I', "ı"), ('İ', "i")]);
        assert_eq!((turkish.searchable(b"i"), turkish.searchable(b"x")), (None, Some('x')));
    }
}
