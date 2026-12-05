//! Test-only URI reference resolution (RFC 3986 section 5.2), so tests can follow a manifest
//! URI the way a player does: against the URL the manifest was fetched from.

/// Resolve `reference` against `base` and return the target.
///
/// `base` is a root-absolute path (`/streams/ace/x.m3u8`) or an absolute `http(s)` URL; its
/// query is ignored. A `reference` that begins with a URI scheme (including an unprefixed id
/// such as `cid:abc/seg/0.ts`) is returned unchanged, exactly as a player would treat it, so
/// a test asserting the resolved route catches a missing `./`.
pub(crate) fn resolve(base: &str, reference: &str) -> String {
    if has_scheme(reference) {
        return reference.to_owned();
    }
    assert!(
        !reference.starts_with("//"),
        "network-path reference: {reference}"
    );
    let (origin, base_path) = match base.split_once("://") {
        Some((scheme, rest)) => {
            let path_start = rest.find('/').unwrap_or(rest.len());
            (
                format!("{scheme}://{}", &rest[..path_start]),
                &rest[path_start..],
            )
        }
        None => (String::new(), base),
    };
    let base_path = base_path.split(['?', '#']).next().unwrap_or_default();
    assert!(
        base_path.starts_with('/'),
        "base path must be absolute: {base}"
    );
    let reference = reference.split('#').next().unwrap_or_default();
    let (ref_path, query) = match reference.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (reference, None),
    };
    let merged = if ref_path.is_empty() {
        base_path.to_owned()
    } else if ref_path.starts_with('/') {
        ref_path.to_owned()
    } else {
        let dir = &base_path[..=base_path.rfind('/').expect("absolute base")];
        format!("{dir}{ref_path}")
    };
    let mut out = origin;
    out.push_str(&remove_dot_segments(&merged));
    if let Some(query) = query {
        out.push('?');
        out.push_str(query);
    }
    out
}

fn has_scheme(reference: &str) -> bool {
    let Some((scheme, _)) = reference.split_once(':') else {
        return false;
    };
    let mut chars = scheme.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
}

fn remove_dot_segments(path: &str) -> String {
    let mut segments: Vec<&str> = Vec::new();
    let parts: Vec<&str> = path.split('/').skip(1).collect();
    for (i, segment) in parts.iter().enumerate() {
        let last = i + 1 == parts.len();
        match *segment {
            "." => {
                if last {
                    segments.push("");
                }
            }
            ".." => {
                segments.pop();
                if last {
                    segments.push("");
                }
            }
            other => segments.push(other),
        }
    }
    format!("/{}", segments.join("/"))
}

#[cfg(test)]
mod tests {
    use super::resolve;

    #[test]
    fn resolves_like_rfc_3986() {
        assert_eq!(resolve("/a/b/c.m3u8", "./d/seg/0.ts"), "/a/b/d/seg/0.ts");
        assert_eq!(
            resolve("/a/b/c.m3u8?x=1", "./seg/0.ts?i=2"),
            "/a/b/seg/0.ts?i=2"
        );
        assert_eq!(resolve("/a/b/c", "../../x/0.m3u8"), "/x/0.m3u8");
        assert_eq!(resolve("/a/b/c", "/root"), "/root");
        assert_eq!(
            resolve("http://h:1/e/a/b.m3u8", "./cid:x~y/seg/1.ts"),
            "http://h:1/e/a/cid:x~y/seg/1.ts"
        );
        // Without the leading `./` the id's `:` makes the reference an absolute URI.
        assert_eq!(resolve("/a/b.m3u8", "cid:x/seg/1.ts"), "cid:x/seg/1.ts");
        assert_eq!(resolve("/a/b.m3u8", "http://o/x.ts"), "http://o/x.ts");
    }
}
