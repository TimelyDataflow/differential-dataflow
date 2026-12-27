//! Names, which are corgi's ([`corgi::ident`]), so that a program and its lambdas agree on what
//! one is: written in any script, and kept in NFC, so that equivalent spellings are one name.

use std::borrow::Cow;

pub use corgi::ident;

/// `text` as a name, in NFC, if all of it is one. `_` is not.
pub(crate) fn whole(text: &str) -> Option<Cow<'_, str>> {
    ident(text).filter(|(_, rest)| rest.is_empty()).map(|(name, _)| name)
}

/// A program's or a trace's name as a client writes it, spelled as the server keeps it: each part
/// of `program::output` that is a name in NFC, and any other, such as `my-program`, as it is.
pub fn canonical(text: &str) -> String {
    text.split("::").map(|part| whole(part).unwrap_or(part.into())).collect::<Vec<_>>().join("::")
}

/// `text`, changed as little as makes it a name.
pub(crate) fn identifier(text: &str) -> String {
    let mut name: String = text.chars().map(|c| if whole(&format!("_{c}")).is_some() { c } else { '_' }).collect();
    if name.is_empty() { name.push('x'); }
    // The label of a numbered input is its digits; its local name is `input<N>`.
    if crate::scope_ir::InputId::is_number(&name) { name.insert_str(0, "input"); }
    if whole(&name).is_none() || crate::ir::KEYWORDS.contains(&name.as_str()) { name.insert_str(0, "x_"); }
    whole(&name).expect("every character may follow the first").into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_change_only_what_is_not_a_name() {
        for (text, name) in [
            ("edges", "edges"), ("数量", "数量"), ("e\u{301}", "\u{e9}"), ("a-b c", "a_b_c"), ("x₂", "x_"), ("x\u{fe0f}", "x_"),
            ("0", "input0"), ("0x", "x_0x"), ("\u{301}x", "x_\u{301}x"), ("let", "x_let"), ("", "x"), ("_", "x__"), ("+", "x__"),
        ] {
            assert_eq!(identifier(text), name, "{text:?}");
            assert_eq!(identifier(name), name);
        }
    }

    #[test]
    fn canonical_names_keep_what_is_not_a_name() {
        assert_eq!(canonical("e\u{301}::e\u{301}"), "\u{e9}::\u{e9}");
        for text in ["p::out", "my-program::out", "diag.elapsed", "e\u{301}-1::out", "3", "::", ""] { assert_eq!(canonical(text), text); }
    }
}
