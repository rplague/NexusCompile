//! The dep-info file rustc writes, rebuilt on the machine that runs cargo.
//!
//! A `.d` file names absolute paths, so it cannot travel between machines:
//! the provider's scratch directories mean nothing to the consumer.

use std::path::Path;

use crate::compile::plan::InputRoots;
use crate::compile::unit::Unit;

/// Plan prefixes of the files rustc reads while compiling.
const SOURCE_PREFIXES: [&str; 3] = ["pkg/", "out/", "unit/"];

/// Render the dep-info file for `unit`.
///
/// rustc's layout: one rule per emitted artifact, a blank line after each,
/// then one empty rule per input so every prerequisite is named.
pub fn render(
    roots: &InputRoots,
    unit: &Unit,
    crate_name: &str,
    suffix: &str,
    out_dir: &Path,
    proc_macro: bool,
) -> Result<Vec<u8>, String> {
    let mut deps = Vec::new();
    for input in &unit.inputs {
        if SOURCE_PREFIXES
            .iter()
            .any(|prefix| input.path.starts_with(prefix))
        {
            deps.push(roots.resolve(&input.path)?);
        }
    }
    if deps.is_empty() {
        return Err("unit has no source inputs".to_string());
    }

    let out = escape(out_dir);
    let mut rules = vec![format!("{out}/{crate_name}{suffix}.d")];
    if proc_macro {
        rules.push(format!("{out}/lib{crate_name}{suffix}.so"));
    } else {
        rules.push(format!("{out}/lib{crate_name}{suffix}.rlib"));
        rules.push(format!("{out}/lib{crate_name}{suffix}.rmeta"));
    }
    let joined = deps
        .iter()
        .map(|path| escape(path))
        .collect::<Vec<_>>()
        .join(" ");

    let mut text = String::new();
    for rule in &rules {
        text.push_str(rule);
        text.push_str(": ");
        text.push_str(&joined);
        text.push_str("\n\n");
    }
    for path in &deps {
        text.push_str(&escape(path));
        text.push_str(":\n");
    }
    Ok(text.into_bytes())
}

/// Escape one path the way rustc does: backslashes and spaces.
fn escape(path: &Path) -> String {
    let text = path.to_string_lossy();
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            ' ' => out.push_str("\\ "),
            other => out.push(other),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, HashMap};

    use crate::compile::unit::{Input, InputSource};
    use crate::compile_protocol::Hash32;

    fn bytes() -> InputSource {
        InputSource::Bytes {
            digest: Hash32([0; 32]),
        }
    }

    fn artifact(marker: u8) -> InputSource {
        InputSource::Artifact {
            unit: crate::compile_protocol::UnitHash(Hash32([marker; 32])),
        }
    }

    fn unit(inputs: &[(&str, InputSource)]) -> Unit {
        Unit {
            toolchain_id: "test".into(),
            cwd: "<TARGET>/pkg".into(),
            args: Vec::new(),
            env: BTreeMap::new(),
            inputs: inputs
                .iter()
                .map(|(path, source)| Input {
                    path: (*path).to_string(),
                    source: source.clone(),
                })
                .collect(),
        }
    }

    fn roots(manifest_dir: &str, out_dir: &str) -> InputRoots {
        let env = HashMap::from([
            ("CARGO_MANIFEST_DIR".to_string(), manifest_dir.to_string()),
            ("OUT_DIR".to_string(), out_dir.to_string()),
        ]);
        InputRoots::discover(Path::new(manifest_dir), &[], &env).unwrap()
    }

    #[test]
    fn render_lists_only_source_inputs() {
        let unit = unit(&[
            ("pkg/src/lib.rs", bytes()),
            ("out/generated.rs", bytes()),
            ("unit/extra.rs", bytes()),
            ("extern/libdep.rlib", artifact(1)),
            ("deps/native/libnative.a", bytes()),
        ]);
        let text = String::from_utf8(render(&roots("/w", "/w/out"), &unit, "demo", "-abc", Path::new("/w/out"), false).unwrap()).unwrap();

        assert!(text.contains("/w/src/lib.rs"));
        assert!(text.contains("/w/out/generated.rs"));
        assert!(text.contains("/w/extra.rs"));
        assert!(!text.contains("libdep.rlib"));
        assert!(!text.contains("libnative.a"));
    }

    #[test]
    fn render_matches_rustc_rule_layout() {
        let unit = unit(&[
            ("pkg/src/a.rs", bytes()),
            ("pkg/src/lib.rs", bytes()),
        ]);
        let text = String::from_utf8(render(&roots("/w", "/w/out"), &unit, "demo", "-abc", Path::new("/w/out"), false).unwrap()).unwrap();
        let deps = "/w/src/a.rs /w/src/lib.rs";

        assert_eq!(
            text,
            format!(
                "/w/out/demo-abc.d: {deps}\n\n\
                 /w/out/libdemo-abc.rlib: {deps}\n\n\
                 /w/out/libdemo-abc.rmeta: {deps}\n\n\
                 /w/src/a.rs:\n\
                 /w/src/lib.rs:\n"
            )
        );
    }

    #[test]
    fn render_uses_so_rule_for_proc_macro() {
        let unit = unit(&[("pkg/src/lib.rs", bytes())]);
        let text = String::from_utf8(render(&roots("/w", "/w/out"), &unit, "demo", "-abc", Path::new("/w/out"), true).unwrap()).unwrap();

        assert!(text.contains("/w/out/libdemo-abc.so: "));
        assert!(!text.contains(".rlib"));
        assert!(!text.contains(".rmeta"));
    }

    #[test]
    fn render_escapes_spaces_in_paths() {
        let unit = unit(&[("pkg/src/lib.rs", bytes())]);
        let text = String::from_utf8(render(&roots("/w dir", "/w dir/out"), &unit, "demo", "", Path::new("/w dir/out"), false).unwrap()).unwrap();

        assert!(text.contains("/w\\ dir/src/lib.rs"));
        assert!(text.contains("/w\\ dir/out/libdemo.rlib: "));
    }
}
