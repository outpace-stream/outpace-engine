//! The wiki's `Property-Reference` page must hold exactly the table that
//! `outpace config schema --format markdown` prints, so the reference never drifts from the
//! registry. Regenerate it with `OUTPACE_TEST_UPDATE_REFERENCE=1 cargo test -p ace-engine
//! --test property_reference`.

use std::path::PathBuf;

const BEGIN: &str = "<!-- BEGIN GENERATED: outpace config schema --format markdown -->\n";
const END: &str = "<!-- END GENERATED -->\n";

fn page_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../docs/wiki/Property-Reference.md")
}

#[test]
fn property_reference_page_matches_the_schema() {
    let path = page_path();
    let page = std::fs::read_to_string(&path)
        .unwrap_or_else(|err| panic!("read {}: {err}", path.display()))
        .replace("\r\n", "\n");
    let start = page
        .find(BEGIN)
        .unwrap_or_else(|| panic!("{} has no `{}` marker", path.display(), BEGIN.trim_end()))
        + BEGIN.len();
    let end = start
        + page[start..]
            .find(END)
            .unwrap_or_else(|| panic!("{} has no `{}` marker", path.display(), END.trim_end()));
    let expected = ace_engine::props::report::schema_markdown();
    if page[start..end] == expected {
        return;
    }
    if std::env::var_os("OUTPACE_TEST_UPDATE_REFERENCE").is_some() {
        let updated = format!("{}{expected}{}", &page[..start], &page[end..]);
        std::fs::write(&path, updated)
            .unwrap_or_else(|err| panic!("write {}: {err}", path.display()));
        return;
    }
    panic!(
        "{} is out of date with the property registry. Regenerate it with \
         `OUTPACE_TEST_UPDATE_REFERENCE=1 cargo test -p ace-engine --test property_reference`.",
        path.display()
    );
}
