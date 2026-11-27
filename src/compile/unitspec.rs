//! Derivation of one rustc compilation unit's inputs from its command line.
//!
//! Every rule below is transcribed from rustc 1.99.0, not from observation:
//!
//! - crate root: `compiler/rustc_session/src/config.rs` (`Options::input`)
//! - module lookup: `compiler/rustc_expand/src/module.rs`
//!   (`mod_file_path`, `mod_file_path_from_attr`, `default_submod_path`,
//!   `DirOwnership`, `mod_dir_path`)
//! - `include!` / `include_str!` / `include_bytes!`:
//!   `compiler/rustc_builtin_macros/src/source_util.rs`
//!   (`expand_include`, `load_binary_file`)
//! - string argument folding: `compiler/rustc_builtin_macros/src/util.rs`
//!   (`expr_to_spanned_string`, which eagerly expands `concat!` and friends)
//!
//! The unit's file closure is derived statically: nothing here executes rustc
//! or reads dep-info.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::fs;
use std::path::{Component, Path, PathBuf};

use syn::ext::IdentExt;
use syn::parse::Parser as _;
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::visit::Visit;

/// One `--extern NAME=PATH` argument.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternArg {
    pub name: String,
    pub path: PathBuf,
}

/// One `-L KIND=DIR` argument.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkPath {
    pub kind: String,
    pub dir: PathBuf,
}

/// The subset of a rustc command line that determines the unit's inputs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustcArgs {
    /// The crate root (`Options::input`).
    pub input: PathBuf,
    pub out_dir: Option<PathBuf>,
    pub emit: Vec<String>,
    pub externs: Vec<ExternArg>,
    pub link_paths: Vec<LinkPath>,
    /// Raw `--cfg` payloads, plus synthetic entries for `--test` and
    /// `-C debug-assertions=on`, mirroring what rustc has set when it expands.
    pub cfgs: Vec<String>,
}

/// One file that belongs to the unit, with its plan-relative logical path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecFile {
    pub logical: String,
    pub real: PathBuf,
}

/// A source construct whose file set cannot be derived without macro expansion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unresolved {
    /// `include!` with an argument that does not fold to a string literal.
    NonLiteralInclude { file: PathBuf, line: usize },
    /// A module-level macro invocation; it may expand to `mod` / `include!`.
    ModuleLevelMacro { file: PathBuf, line: usize },
    /// A file that is outside the workspace, so it has no plan path.
    OutsideWorkspace { file: PathBuf },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnitError {
    Arg(String),
    MultipleCandidates {
        module: String,
        first: PathBuf,
        second: PathBuf,
    },
    /// Mirrors rustc's E0583: a module that is not removed by `#[cfg]` has no
    /// source file at either candidate path.
    ModuleFileNotFound {
        module: String,
        first: PathBuf,
        second: PathBuf,
    },
    Circular(Vec<PathBuf>),
    Io(String),
    Parse(String),
}

impl fmt::Display for UnitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Arg(message) => write!(f, "{message}"),
            Self::MultipleCandidates {
                module,
                first,
                second,
            } => write!(
                f,
                "module `{module}` has two candidates: {} and {}",
                first.display(),
                second.display()
            ),
            Self::ModuleFileNotFound {
                module,
                first,
                second,
            } => write!(
                f,
                "file not found for module `{module}`: expected {} or {}",
                first.display(),
                second.display()
            ),
            Self::Circular(paths) => {
                let rendered: Vec<String> = paths.iter().map(|p| p.display().to_string()).collect();
                write!(f, "circular module inclusion: {}", rendered.join(" -> "))
            }
            Self::Io(message) => write!(f, "{message}"),
            Self::Parse(message) => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for UnitError {}

/// Directory layout the logical plan paths are derived from.
#[derive(Debug, Clone, Copy)]
pub struct UnitLayout<'a> {
    /// Workspace root (`CARGO_MANIFEST_DIR` for the wrapper's cwd).
    pub cwd: &'a Path,
    /// The compiled package's root directory.
    pub manifest_dir: &'a Path,
    /// `OUT_DIR` when the unit has a build script.
    pub out_dir: Option<&'a Path>,
}

/// Parse the arguments that decide which files the compile reads.
///
/// Only four options are inspected, in both their separated and attached
/// forms. The crate root is the last free argument that names an existing
/// file: cargo places the source file among other free-argument values, and
/// no option value it emits is an existing file.
pub fn parse_args(argv: &[String], cwd: &Path) -> Result<RustcArgs, UnitError> {
    let mut out_dir = None;
    let mut emit = Vec::new();
    let mut externs = Vec::new();
    let mut link_paths = Vec::new();
    let mut cfgs: Vec<String> = Vec::new();
    let mut free: Vec<&String> = Vec::new();

    let mut index = 0;
    while index < argv.len() {
        let arg = &argv[index];

        if arg == "--extern" {
            let value = argv
                .get(index + 1)
                .ok_or_else(|| UnitError::Arg("--extern requires a value".into()))?;
            externs.push(parse_extern(value, cwd)?);
            index += 2;
            continue;
        }
        if let Some(value) = arg.strip_prefix("--extern=") {
            externs.push(parse_extern(value, cwd)?);
            index += 1;
            continue;
        }
        if arg == "--out-dir" {
            let value = argv
                .get(index + 1)
                .ok_or_else(|| UnitError::Arg("--out-dir requires a value".into()))?;
            out_dir = Some(resolve(cwd, value));
            index += 2;
            continue;
        }
        if let Some(value) = arg.strip_prefix("--out-dir=") {
            out_dir = Some(resolve(cwd, value));
            index += 1;
            continue;
        }
        if arg == "--emit" {
            let value = argv
                .get(index + 1)
                .ok_or_else(|| UnitError::Arg("--emit requires a value".into()))?;
            emit = split_emit(value);
            index += 2;
            continue;
        }
        if let Some(value) = arg.strip_prefix("--emit=") {
            emit = split_emit(value);
            index += 1;
            continue;
        }
        if arg == "-L" {
            let value = argv
                .get(index + 1)
                .ok_or_else(|| UnitError::Arg("-L requires a value".into()))?;
            link_paths.push(parse_link(value, cwd));
            index += 2;
            continue;
        }
        if let Some(value) = arg.strip_prefix("-L") {
            link_paths.push(parse_link(value, cwd));
            index += 1;
            continue;
        }
        if let Some(value) = arg.strip_prefix("--cfg=") {
            cfgs.push(value.to_string());
            index += 1;
            continue;
        }
        if arg == "--cfg" {
            let value = argv
                .get(index + 1)
                .ok_or_else(|| UnitError::Arg("--cfg requires a value".into()))?;
            cfgs.push(value.clone());
            index += 2;
            continue;
        }
        if arg == "--test" {
            cfgs.push("test".into());
            index += 1;
            continue;
        }
        if let Some(value) = arg.strip_prefix("-C") {
            let value = if value.is_empty() {
                match argv.get(index + 1) {
                    Some(next) => next.clone(),
                    None => {
                        index += 1;
                        continue;
                    }
                }
            } else {
                value.to_string()
            };
            if matches!(
                value.as_str(),
                "debug-assertions=on" | "debug-assertions=yes" | "debug-assertions=true"
            ) {
                cfgs.push("debug_assertions".into());
            }
            index += if arg == "-C" { 2 } else { 1 };
            continue;
        }

        if !arg.starts_with('-') {
            free.push(arg);
        }
        index += 1;
    }

    let input = free
        .iter()
        .rev()
        .map(|value| resolve(cwd, value))
        .find(|path| path.is_file())
        .ok_or_else(|| UnitError::Arg("missing crate root".into()))?;

    Ok(RustcArgs {
        input,
        out_dir,
        emit,
        externs,
        link_paths,
        cfgs,
    })
}

/// Walk the module tree of `args.input` and return every file the unit reads.
pub fn walk_unit(
    args: &RustcArgs,
    layout: &UnitLayout<'_>,
    env: &HashMap<String, String>,
) -> Result<(Vec<SpecFile>, Vec<Unresolved>), UnitError> {
    let root = normalize(&args.input);
    let cfgs = CfgSet::from_values(
        &args.cfgs,
        env.get("TARGET").map(String::as_str).unwrap_or_default(),
    );
    let mut walker = Walker::new(layout, env, cfgs);
    let state = ModState {
        dir_path: root
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from(".")),
        relative: None,
    };
    walker.scan_file(&root, &state)?;
    let mut files: Vec<SpecFile> = walker
        .files
        .into_iter()
        .map(|(logical, real)| SpecFile { logical, real })
        .collect();
    files.sort_by(|left, right| left.logical.cmp(&right.logical));
    Ok((files, walker.unresolved))
}

fn split_emit(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_string)
        .collect()
}

fn parse_extern(value: &str, cwd: &Path) -> Result<ExternArg, UnitError> {
    let (name, path) = match value.split_once('=') {
        Some((name, path)) => (name.to_string(), path),
        None => {
            let stem = Path::new(value)
                .file_stem()
                .map(|stem| stem.to_string_lossy().into_owned())
                .ok_or_else(|| UnitError::Arg(format!("invalid --extern value: {value}")))?;
            (stem, value)
        }
    };
    if name.is_empty() || path.is_empty() {
        return Err(UnitError::Arg(format!("invalid --extern value: {value}")));
    }
    Ok(ExternArg {
        name,
        path: resolve(cwd, path),
    })
}

fn parse_link(value: &str, cwd: &Path) -> LinkPath {
    match value.split_once('=') {
        Some((kind, dir)) => LinkPath {
            kind: kind.to_string(),
            dir: resolve(cwd, dir),
        },
        None => LinkPath {
            kind: String::new(),
            dir: resolve(cwd, value),
        },
    }
}

/// Resolve a command-line path against the working directory.
pub fn resolve(cwd: &Path, value: &str) -> PathBuf {
    let path = Path::new(value);
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    };
    normalize(&joined)
}

/// Lexically normalize a path: drop `.`, fold `..`, keep no symlink lookup.
pub fn normalize(path: &Path) -> PathBuf {
    let mut result = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                let popped = result.pop();
                if !popped {
                    result.push("..");
                }
            }
            other => result.push(other.as_os_str()),
        }
    }
    result
}

/// Three-valued result of a `#[cfg]` predicate.
///
/// `Unknown` covers predicates rustc derives from the target or from `-C`
/// flags (they never appear in the `--cfg` list) and anything this walker does
/// not model.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Truth {
    True,
    False,
    Unknown,
}

fn and(left: Truth, right: Truth) -> Truth {
    match (left, right) {
        (Truth::False, _) | (_, Truth::False) => Truth::False,
        (Truth::True, Truth::True) => Truth::True,
        _ => Truth::Unknown,
    }
}

fn or(left: Truth, right: Truth) -> Truth {
    match (left, right) {
        (Truth::True, _) | (_, Truth::True) => Truth::True,
        (Truth::False, Truth::False) => Truth::False,
        _ => Truth::Unknown,
    }
}

fn negate(value: Truth) -> Truth {
    match value {
        Truth::True => Truth::False,
        Truth::False => Truth::True,
        Truth::Unknown => Truth::Unknown,
    }
}

/// The `cfg` set rustc has when it expands a unit, reconstructed from argv.
#[derive(Debug, Default)]
struct CfgSet {
    flags: HashSet<String>,
    features: HashSet<String>,
    target: String,
}

/// Predicates rustc derives from the target, never from `--cfg`.
const TARGET_PREDICATES: [&str; 9] = [
    "target_arch",
    "target_os",
    "target_family",
    "target_env",
    "target_vendor",
    "target_pointer_width",
    "target_endian",
    "target_feature",
    "panic",
];

impl CfgSet {
    fn from_values(values: &[String], target: &str) -> Self {
        let mut set = Self {
            target: target.to_string(),
            ..Self::default()
        };
        for value in values {
            match value.split_once('=') {
                Some((key, raw)) if key.trim() == "feature" => {
                    set.features
                        .insert(raw.trim().trim_matches('"').to_string());
                }
                // `key = "value"` for anything but `feature` is not modelled.
                Some(_) => {}
                None => {
                    set.flags.insert(value.trim().to_string());
                }
            }
        }
        set
    }

    /// AND of every `#[cfg]` attribute; `cfg_attr` is undecidable.
    fn truth(&self, attrs: &[syn::Attribute]) -> Truth {
        let mut result = Truth::True;
        for attr in attrs {
            if attr.path().is_ident("cfg") {
                result = and(result, self.eval_attr(attr));
            } else if attr.path().is_ident("cfg_attr") {
                result = and(result, Truth::Unknown);
            }
        }
        result
    }

    fn eval_attr(&self, attr: &syn::Attribute) -> Truth {
        let Ok(args) = attr
            .parse_args_with(Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated)
        else {
            return Truth::Unknown;
        };
        args.iter()
            .fold(Truth::True, |acc, meta| and(acc, self.eval_meta(meta)))
    }

    fn eval_meta(&self, meta: &syn::Meta) -> Truth {
        match meta {
            syn::Meta::Path(path) => {
                let Some(ident) = path.get_ident() else {
                    return Truth::Unknown;
                };
                let name = ident.unraw().to_string();
                if name == "unix" || name == "windows" {
                    if self.target.is_empty() {
                        return Truth::Unknown;
                    }
                    let is_windows = self.target.contains("windows");
                    return if (name == "windows") == is_windows {
                        Truth::True
                    } else {
                        Truth::False
                    };
                }
                if self.flags.contains(&name) {
                    return Truth::True;
                }
                if TARGET_PREDICATES.contains(&name.as_str()) {
                    return Truth::Unknown;
                }
                Truth::False
            }
            syn::Meta::NameValue(entry) => {
                let Some(ident) = entry.path.get_ident() else {
                    return Truth::Unknown;
                };
                if ident.unraw() == "feature"
                    && let syn::Expr::Lit(syn::ExprLit {
                        lit: syn::Lit::Str(value),
                        ..
                    }) = &entry.value
                {
                    return if self.features.contains(&value.value()) {
                        Truth::True
                    } else {
                        Truth::False
                    };
                }
                Truth::Unknown
            }
            syn::Meta::List(list) => {
                let Some(ident) = list.path.get_ident() else {
                    return Truth::Unknown;
                };
                let name = ident.unraw().to_string();
                let Ok(items) =
                    list.parse_args_with(Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated)
                else {
                    return Truth::Unknown;
                };
                match name.as_str() {
                    "all" => items
                        .iter()
                        .fold(Truth::True, |acc, item| and(acc, self.eval_meta(item))),
                    "any" => items
                        .iter()
                        .fold(Truth::False, |acc, item| or(acc, self.eval_meta(item))),
                    "not" => match items.first() {
                        Some(item) => negate(self.eval_meta(item)),
                        None => Truth::Unknown,
                    },
                    _ => Truth::Unknown,
                }
            }
        }
    }
}

/// Module lookup state: where submodules are searched from.
struct ModState {
    dir_path: PathBuf,
    /// `Some("foo")` when the current file is `foo.rs` (`DirOwnership::Owned`).
    relative: Option<String>,
}

struct Walker<'a> {
    layout: &'a UnitLayout<'a>,
    env: &'a HashMap<String, String>,
    cfgs: CfgSet,
    files: BTreeMap<String, PathBuf>,
    unresolved: Vec<Unresolved>,
    stack: Vec<PathBuf>,
}

impl<'a> Walker<'a> {
    fn new(layout: &'a UnitLayout<'a>, env: &'a HashMap<String, String>, cfgs: CfgSet) -> Self {
        Self {
            layout,
            env,
            cfgs,
            files: BTreeMap::new(),
            unresolved: Vec::new(),
            stack: Vec::new(),
        }
    }

    fn logical_for(&self, real: &Path) -> Option<String> {
        let real = normalize(real);
        if let Some(out_dir) = self.layout.out_dir {
            let out_dir = normalize(out_dir);
            if let Ok(rest) = real.strip_prefix(&out_dir) {
                return Some(join_logical("out", rest));
            }
        }
        let manifest = normalize(self.layout.manifest_dir);
        if let Ok(rest) = real.strip_prefix(&manifest) {
            return Some(join_logical("pkg", rest));
        }
        let cwd = normalize(self.layout.cwd);
        if let Ok(rest) = real.strip_prefix(&cwd) {
            return Some(join_logical("unit", rest));
        }
        None
    }

    fn add(&mut self, real: &Path) {
        let real = normalize(real);
        match self.logical_for(&real) {
            Some(logical) => {
                self.files.entry(logical).or_insert(real);
            }
            None => self.push_unresolved(Unresolved::OutsideWorkspace { file: real }),
        }
    }

    fn push_unresolved(&mut self, item: Unresolved) {
        if !self.unresolved.contains(&item) {
            self.unresolved.push(item);
        }
    }

    fn scan_file(&mut self, real: &Path, state: &ModState) -> Result<(), UnitError> {
        let real = normalize(real);
        if self.stack.contains(&real) {
            let mut cycle: Vec<PathBuf> = self.stack.clone();
            cycle.push(real);
            return Err(UnitError::Circular(cycle));
        }
        let source = match fs::read_to_string(&real) {
            Ok(source) => source,
            Err(error) => {
                return Err(UnitError::Io(format!(
                    "read {}: {error}",
                    real.display()
                )));
            }
        };
        let file = syn::parse_file(&source)
            .map_err(|error| UnitError::Parse(format!("parse {}: {error}", real.display())))?;

        self.scan_parsed(&real, &file, state)
    }

    /// Record one parsed file and everything it pulls in.
    ///
    /// rustc treats a file reached through `mod` and a file reached through
    /// `include!` the same way: it parses it, expands its items, and then
    /// expands every macro in it (`expand_include` in
    /// `rustc_builtin_macros/src/source_util.rs`). One routine for both keeps
    /// that rule in one place.
    fn scan_parsed(
        &mut self,
        real: &Path,
        file: &syn::File,
        state: &ModState,
    ) -> Result<(), UnitError> {
        self.add(real);
        self.stack.push(real.to_path_buf());
        self.scan_items(&file.items, real, state)?;
        {
            let mut visitor = IncludeVisitor {
                walker: self,
                containing: real.to_path_buf(),
            };
            visitor.visit_file(file);
        }
        self.stack.pop();
        Ok(())
    }

    fn scan_items(
        &mut self,
        items: &[syn::Item],
        containing: &Path,
        state: &ModState,
    ) -> Result<(), UnitError> {
        for item in items {
            match item {
                syn::Item::Mod(item_mod) => self.scan_mod(item_mod, containing, state)?,
                syn::Item::Macro(item_macro) => {
                    if item_macro.ident.is_some() {
                        // `macro_rules!` only defines a macro; it loads no file.
                        continue;
                    }
                    let Some(name) = macro_name(&item_macro.mac) else {
                        continue;
                    };
                    match name.as_str() {
                        "include" | "include_str" | "include_bytes" => {
                            self.scan_include(&item_macro.mac, &name, containing)?;
                        }
                        _ => self.push_unresolved(Unresolved::ModuleLevelMacro {
                            file: containing.to_path_buf(),
                            line: item_macro.span().start().line,
                        }),
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn scan_mod(
        &mut self,
        item_mod: &syn::ItemMod,
        containing: &Path,
        state: &ModState,
    ) -> Result<(), UnitError> {
        let path_attr = path_attr(&item_mod.attrs)?;
        // rustc derives module paths from `Ident::name`, which never carries
        // the `r#` prefix that `Display` adds for raw identifiers.
        let name = item_mod.ident.unraw().to_string();

        // `cfg` is evaluated before module lookup: a disabled declaration is
        // removed together with its inline items and its file is never read.
        if self.cfgs.truth(&item_mod.attrs) == Truth::False {
            return Ok(());
        }

        if let Some((_, items)) = &item_mod.content {
            let next = match path_attr {
                Some(path) => ModState {
                    dir_path: normalize(&state.dir_path.join(path)),
                    relative: None,
                },
                None => {
                    let mut dir_path = state.dir_path.clone();
                    if let Some(relative) = &state.relative {
                        dir_path = dir_path.join(relative);
                    }
                    dir_path = dir_path.join(&name);
                    ModState {
                        dir_path,
                        relative: None,
                    }
                }
            };
            return self.scan_items(items, containing, &next);
        }

        let (file, next) = match path_attr {
            Some(path) => {
                let file = normalize(&state.dir_path.join(path));
                let dir_path = file
                    .parent()
                    .map(Path::to_path_buf)
                    .unwrap_or_else(|| state.dir_path.clone());
                (
                    file,
                    ModState {
                        dir_path,
                        relative: None,
                    },
                )
            }
            None => {
                let prefix = state
                    .relative
                    .as_ref()
                    .map(|relative| format!("{relative}/"))
                    .unwrap_or_default();
                let first = normalize(&state.dir_path.join(format!("{prefix}{name}.rs")));
                let second = normalize(&state.dir_path.join(format!("{prefix}{name}/mod.rs")));
                match (first.is_file(), second.is_file()) {
                    (true, true) => {
                        return Err(UnitError::MultipleCandidates {
                            module: name,
                            first,
                            second,
                        });
                    }
                    (true, false) => {
                        let dir_path = first
                            .parent()
                            .map(Path::to_path_buf)
                            .unwrap_or_else(|| state.dir_path.clone());
                        (
                            first,
                            ModState {
                                dir_path,
                                relative: Some(name),
                            },
                        )
                    }
                    (false, true) => {
                        let dir_path = second
                            .parent()
                            .map(Path::to_path_buf)
                            .unwrap_or_else(|| state.dir_path.clone());
                        (
                            second,
                            ModState {
                                dir_path,
                                relative: None,
                            },
                        )
                    }
                    // rustc only reaches this point for a declaration that
                    // `#[cfg]` did not remove, where a missing file is E0583.
                    (false, false) => {
                        return Err(UnitError::ModuleFileNotFound {
                            module: name,
                            first,
                            second,
                        });
                    }
                }
            }
        };

        self.scan_file(&file, &next)
    }

    fn scan_include(
        &mut self,
        mac: &syn::Macro,
        name: &str,
        containing: &Path,
    ) -> Result<(), UnitError> {
        let line = mac.span().start().line;
        let Some(value) = fold_str_tokens(&mac.tokens, self.env) else {
            self.push_unresolved(Unresolved::NonLiteralInclude {
                file: containing.to_path_buf(),
                line,
            });
            return Ok(());
        };
        let base = containing
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        let real = resolve(&base, &value);
        if !real.is_file() {
            return Err(UnitError::Io(format!(
                "include {}: file not found",
                real.display()
            )));
        }
        self.add(&real);
        if name != "include" {
            return Ok(());
        }

        // `include!` resets the module context to the included file's
        // directory (`expand_include` in `source_util.rs`).
        let Ok(source) = fs::read_to_string(&real) else {
            return Ok(());
        };
        let file = match syn::parse_file(&source) {
            Ok(file) => file,
            Err(_) => {
                // `include!` also works in expression position, where rustc
                // parses the file as an expression. Its macros are expanded
                // all the same, so they are inputs too.
                let Ok(expr) = syn::parse_str::<syn::Expr>(&source) else {
                    return Ok(());
                };
                let mut visitor = IncludeVisitor {
                    walker: self,
                    containing: real.clone(),
                };
                visitor.visit_expr(&expr);
                return Ok(());
            }
        };
        let state = ModState {
            dir_path: real
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_else(|| base.clone()),
            relative: None,
        };
        let real = normalize(&real);
        if self.stack.contains(&real) {
            let mut cycle: Vec<PathBuf> = self.stack.clone();
            cycle.push(real);
            return Err(UnitError::Circular(cycle));
        }
        self.scan_parsed(&real, &file, &state)
    }
}

struct IncludeVisitor<'a, 'b> {
    walker: &'a mut Walker<'b>,
    containing: PathBuf,
}

impl<'ast> Visit<'ast> for IncludeVisitor<'_, '_> {
    fn visit_item(&mut self, item: &'ast syn::Item) {
        // Item-position macros are handled by `scan_items`, which also resets
        // the module context for `include!`.
        if matches!(item, syn::Item::Macro(_)) {
            return;
        }
        syn::visit::visit_item(self, item);
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        if let Some(name) = macro_name(mac)
            && matches!(name.as_str(), "include" | "include_str" | "include_bytes")
        {
            let _ = self.walker.scan_include(mac, &name, &self.containing);
        }
    }
}

fn macro_name(mac: &syn::Macro) -> Option<String> {
    mac.path
        .segments
        .last()
        .map(|segment| segment.ident.to_string())
}

fn path_attr(attrs: &[syn::Attribute]) -> Result<Option<String>, UnitError> {
    for attr in attrs {
        if !attr.path().is_ident("path") {
            continue;
        }
        if let syn::Meta::NameValue(name_value) = &attr.meta
            && let syn::Expr::Lit(syn::ExprLit {
                lit: syn::Lit::Str(value),
                ..
            }) = &name_value.value
        {
            return Ok(Some(value.value()));
        }
        // rustc rejects a non-literal `#[path]` with a fatal error.
        return Err(UnitError::Arg(
            "`#[path]` requires a string literal".into(),
        ));
    }
    Ok(None)
}

fn fold_str_tokens(
    tokens: &proc_macro2::TokenStream,
    env: &HashMap<String, String>,
) -> Option<String> {
    let expr: syn::Expr = syn::parse2(tokens.clone()).ok()?;
    fold_str(&expr, env)
}

/// Fold an expression to a string the way `expr_to_spanned_string` does after
/// eager expansion: literals, `concat!`, `env!` and `option_env!`.
fn fold_str(expr: &syn::Expr, env: &HashMap<String, String>) -> Option<String> {
    match expr {
        syn::Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Str(value),
            ..
        }) => Some(value.value()),
        syn::Expr::Paren(paren) => fold_str(&paren.expr, env),
        syn::Expr::Group(group) => fold_str(&group.expr, env),
        syn::Expr::Macro(expr_macro) => {
            let name = macro_name(&expr_macro.mac)?;
            match name.as_str() {
                "concat" => {
                    let parser = syn::punctuated::Punctuated::<syn::Expr, syn::Token![,]>::parse_terminated;
                    let exprs = parser.parse2(expr_macro.mac.tokens.clone()).ok()?;
                    let mut result = String::new();
                    for expr in exprs {
                        result.push_str(&fold_str(&expr, env)?);
                    }
                    Some(result)
                }
                "env" | "option_env" => {
                    let key: syn::LitStr = syn::parse2(expr_macro.mac.tokens.clone()).ok()?;
                    env.get(&key.value()).cloned()
                }
                _ => None,
            }
        }
        _ => None,
    }
}

fn join_logical(prefix: &str, rest: &Path) -> String {
    format!("{prefix}/{}", rest.to_string_lossy().replace('\\', "/"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(tag: &str) -> Self {
            let id = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "nexuscompile-unitspec-{tag}-{}-{id}",
                std::process::id()
            ));
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }

        fn write(&self, relative: &str, content: &str) -> PathBuf {
            let path = self.path.join(relative);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, content).unwrap();
            path
        }

        fn layout(&self) -> UnitLayout<'_> {
            UnitLayout {
                cwd: &self.path,
                manifest_dir: &self.path,
                out_dir: None,
            }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|item| item.to_string()).collect()
    }

    fn empty_env() -> HashMap<String, String> {
        HashMap::new()
    }

    /// Real cargo always sets `TARGET`; without it `#[cfg(windows)]` and
    /// friends are undecidable.
    fn linux_env() -> HashMap<String, String> {
        HashMap::from([("TARGET".to_string(), "x86_64-unknown-linux-gnu".to_string())])
    }

    fn args_for(input: PathBuf) -> RustcArgs {
        RustcArgs {
            input,
            out_dir: None,
            emit: vec!["dep-info".into(), "metadata".into(), "link".into()],
            externs: Vec::new(),
            link_paths: Vec::new(),
            cfgs: Vec::new(),
        }
    }

    #[test]
    fn extern_and_link_forms_are_equivalent() {
        let dir = TempDir::new("args");
        let lib = dir.write("src/lib.rs", "pub fn demo() {}\n");
        let lib = lib.display().to_string();
        let cwd = &dir.path;

        let separated = parse_args(
            &strings(&[
                "--extern",
                "a=/tmp/liba.rlib",
                "--extern",
                "b=/tmp/libb.rmeta",
                "-L",
                "dependency=/tmp/deps",
                "-L",
                "/tmp/native",
                "--out-dir",
                "/tmp/out",
                "--emit",
                "dep-info,metadata,link",
                &lib,
            ]),
            cwd,
        )
        .unwrap();

        let attached = parse_args(
            &strings(&[
                "--extern=a=/tmp/liba.rlib",
                "--extern=b=/tmp/libb.rmeta",
                "-Ldependency=/tmp/deps",
                "-L/tmp/native",
                "--out-dir=/tmp/out",
                "--emit=dep-info,metadata,link",
                &lib,
            ]),
            cwd,
        )
        .unwrap();

        assert_eq!(separated, attached);
        assert_eq!(separated.externs.len(), 2);
        assert_eq!(separated.externs[0].name, "a");
        assert_eq!(separated.externs[0].path, PathBuf::from("/tmp/liba.rlib"));
        assert_eq!(separated.link_paths[0].kind, "dependency");
        assert_eq!(separated.link_paths[1].kind, "");
        assert_eq!(
            separated.emit,
            vec![
                "dep-info".to_string(),
                "metadata".into(),
                "link".into()
            ]
        );
        assert_eq!(separated.out_dir, Some(PathBuf::from("/tmp/out")));
    }

    #[test]
    fn crate_root_is_the_last_existing_free_argument() {
        let dir = TempDir::new("root");
        let lib = dir.write("src/lib.rs", "pub fn demo() {}\n");

        let args = parse_args(
            &strings(&[
                "--crate-name",
                "demo",
                &lib.display().to_string(),
                "--out-dir",
                "/tmp/out",
                "-C",
                "metadata=abc123",
                "--check-cfg",
                "cfg(demo)",
            ]),
            &dir.path,
        )
        .unwrap();

        assert_eq!(args.input, normalize(&lib));
    }

    #[test]
    fn missing_crate_root_is_rejected() {
        let dir = TempDir::new("noroot");
        fs::create_dir_all(dir.path.join("src")).unwrap();
        let error = parse_args(&strings(&["--crate-name", "demo"]), &dir.path).unwrap_err();
        assert!(matches!(error, UnitError::Arg(_)));
    }

    #[test]
    fn module_tree_follows_rustc_rules() {
        let dir = TempDir::new("tree");
        let root = dir.write(
            "src/lib.rs",
            r#"
mod plain;
mod nested;
#[path = "aliased/renamed.rs"]
mod aliased;
mod inline {
    mod child;
}
#[cfg(windows)]
mod windows_only;
"#,
        );
        dir.write("src/plain.rs", "pub fn plain() {}\n");
        dir.write("src/nested/mod.rs", "mod child;\n");
        dir.write("src/nested/child.rs", "pub fn child() {}\n");
        // A `#[path]` module is treated like `mod.rs`: its children are
        // siblings, not `<stem>/` children.
        dir.write("src/aliased/renamed.rs", "mod sibling;\n");
        dir.write("src/aliased/sibling.rs", "pub fn sibling() {}\n");
        dir.write("src/inline/child.rs", "pub fn inline_child() {}\n");

        let args = args_for(root);
        let (files, unresolved) = walk_unit(&args, &dir.layout(), &linux_env()).unwrap();
        let logical: Vec<&str> = files.iter().map(|file| file.logical.as_str()).collect();

        assert_eq!(
            logical,
            vec![
                "pkg/src/aliased/renamed.rs",
                "pkg/src/aliased/sibling.rs",
                "pkg/src/inline/child.rs",
                "pkg/src/lib.rs",
                "pkg/src/nested/child.rs",
                "pkg/src/nested/mod.rs",
                "pkg/src/plain.rs",
            ]
        );
        assert!(unresolved.is_empty(), "{unresolved:?}");
    }

    #[test]
    fn ambiguous_module_is_rejected() {
        let dir = TempDir::new("ambiguous");
        let root = dir.write("src/lib.rs", "mod dup;\n");
        dir.write("src/dup.rs", "pub fn first() {}\n");
        dir.write("src/dup/mod.rs", "pub fn second() {}\n");

        let error = walk_unit(&args_for(root), &dir.layout(), &empty_env()).unwrap_err();
        assert!(matches!(error, UnitError::MultipleCandidates { .. }));
    }

    #[test]
    fn include_folds_and_resets_module_context() {
        let dir = TempDir::new("include");
        let out_dir = dir.path.join("out");
        let out_dir_str = out_dir.display().to_string();
        let root = dir.write(
            "src/lib.rs",
            r#"
include!("frag/items.rs");
include!(concat!(env!("OUT_DIR"), "/generated.rs"));
include!(opaque!());
"#,
        );
        // `items.rs` declares a module; `include!` makes its children
        // siblings of `items.rs`.
        dir.write("src/frag/items.rs", "mod sibling;\n");
        dir.write("src/frag/sibling.rs", "pub fn sibling() {}\n");
        dir.write("out/generated.rs", "pub fn generated() {}\n");

        let mut env = HashMap::new();
        env.insert("OUT_DIR".to_string(), out_dir_str.clone());
        let layout = UnitLayout {
            cwd: &dir.path,
            manifest_dir: &dir.path,
            out_dir: Some(&out_dir),
        };

        let (files, unresolved) = walk_unit(&args_for(root), &layout, &env).unwrap();
        let logical: Vec<&str> = files.iter().map(|file| file.logical.as_str()).collect();

        assert_eq!(
            logical,
            vec![
                "out/generated.rs",
                "pkg/src/frag/items.rs",
                "pkg/src/frag/sibling.rs",
                "pkg/src/lib.rs",
            ]
        );
        assert_eq!(unresolved.len(), 1);
        assert!(matches!(
            unresolved[0],
            Unresolved::NonLiteralInclude { .. }
        ));
    }

    #[test]
    fn include_of_file_scans_macros_in_function_bodies() {
        let dir = TempDir::new("include-macros");
        let root = dir.write(
            "src/lib.rs",
            r#"
include!("lang.rs");
pub fn expr() -> usize { include!("expr.rs") }
"#,
        );
        dir.write(
            "src/lang.rs",
            r#"
pub struct Lang;
impl Lang {
    pub fn root(self) -> &'static [u8] { include_bytes!("../tries/af.bin") }
}
"#,
        );
        // Not parseable as items, so this exercises the expression branch.
        dir.write("src/expr.rs", r#"include_str!("../tries/af.txt").len()"#);
        fs::create_dir_all(dir.path.join("tries")).unwrap();
        fs::write(dir.path.join("tries/af.bin"), b"trie").unwrap();
        dir.write("tries/af.txt", "text");

        let (files, unresolved) = walk_unit(&args_for(root), &dir.layout(), &empty_env()).unwrap();
        let logical: Vec<&str> = files.iter().map(|file| file.logical.as_str()).collect();

        assert_eq!(
            logical,
            vec![
                "pkg/src/expr.rs",
                "pkg/src/lang.rs",
                "pkg/src/lib.rs",
                "pkg/tries/af.bin",
                "pkg/tries/af.txt",
            ]
        );
        assert!(unresolved.is_empty());
    }

    #[test]
    fn module_level_macro_is_unresolved() {
        let dir = TempDir::new("macro");
        let root = dir.write(
            "src/lib.rs",
            r#"
bitflags! { pub struct Flags: u32 { const A = 1; } }
macro_rules! helper { () => {}; }
"#,
        );

        let (files, unresolved) = walk_unit(&args_for(root), &dir.layout(), &empty_env()).unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(unresolved.len(), 1);
        assert!(matches!(unresolved[0], Unresolved::ModuleLevelMacro { .. }));
    }

    // ---- differential harness: our walk vs rustc's own dep-info ----

    fn run_rustc(root: &Path, src: &Path, cfgs: &[&str]) -> std::process::Output {
        let out = root.join("rustc-out");
        fs::create_dir_all(&out).unwrap();
        let mut command = std::process::Command::new("rustc");
        command
            .arg("--crate-name")
            .arg("walk")
            .arg("--crate-type")
            .arg("lib")
            .arg("--edition")
            .arg("2021")
            .arg("--emit=dep-info")
            .arg("--out-dir")
            .arg(&out)
            .arg(src);
        for cfg in cfgs {
            command.arg("--cfg").arg(cfg);
        }
        command.output().expect("spawn rustc")
    }

    /// Files rustc actually read, as paths relative to `root`.
    fn rustc_depinfo(root: &Path, src: &Path, cfgs: &[&str]) -> BTreeSet<String> {
        let output = run_rustc(root, src, cfgs);
        assert!(
            output.status.success(),
            "rustc rejected the fixture: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let text = fs::read_to_string(root.join("rustc-out/walk.d")).expect("rustc dep-info");
        let joined = text.replace("\\\n", " ");
        let mut files = BTreeSet::new();
        for line in joined.lines() {
            let Some((_, deps)) = line.split_once(':') else {
                continue;
            };
            for dep in deps.split_whitespace() {
                if let Ok(rest) = Path::new(dep).strip_prefix(root) {
                    files.insert(rest.to_string_lossy().into_owned());
                }
            }
        }
        files
    }

    /// Files our walker derives, in the same `root`-relative form.
    fn walk_inputs(root: &Path, src: &Path, cfgs: &[&str]) -> BTreeSet<String> {
        let layout = UnitLayout {
            cwd: root,
            manifest_dir: root,
            out_dir: None,
        };
        let mut args = args_for(src.to_path_buf());
        args.emit.clear();
        args.cfgs = cfgs.iter().map(|cfg| cfg.to_string()).collect();
        let (files, _unresolved) = walk_unit(&args, &layout, &empty_env()).expect("walk_unit");
        files
            .iter()
            .filter_map(|file| file.logical.strip_prefix("pkg/").map(str::to_string))
            .collect()
    }

    fn assert_same(root: &Path, src: &Path, cfgs: &[&str]) {
        let rustc = rustc_depinfo(root, src, cfgs);
        let walk = walk_inputs(root, src, cfgs);
        let missing: Vec<&String> = rustc.difference(&walk).collect();
        let extra: Vec<&String> = walk.difference(&rustc).collect();
        assert!(
            missing.is_empty() && extra.is_empty(),
            "unitspec missing: {missing:?}\nrustc   extra:    {extra:?}"
        );
    }

    fn assert_both_reject(root: &Path, src: &Path, cfgs: &[&str]) {
        let output = run_rustc(root, src, cfgs);
        assert!(
            !output.status.success(),
            "rustc accepted a construct it must reject"
        );
        let layout = UnitLayout {
            cwd: root,
            manifest_dir: root,
            out_dir: None,
        };
        let mut args = args_for(src.to_path_buf());
        args.cfgs = cfgs.iter().map(|cfg| cfg.to_string()).collect();
        let walked = walk_unit(&args, &layout, &empty_env());
        assert!(
            walked.is_err(),
            "unitspec accepted a construct rustc rejects"
        );
    }

    #[test]
    fn depinfo_plain_module() {
        let dir = TempDir::new("diff-plain");
        dir.write("src/lib.rs", "mod plain;\npub fn demo() {}\n");
        dir.write("src/plain.rs", "pub fn plain() {}\n");
        assert_same(&dir.path, &dir.path.join("src/lib.rs"), &[]);
    }

    #[test]
    fn depinfo_raw_ident_module() {
        let dir = TempDir::new("diff-raw");
        dir.write("src/lib.rs", "pub(crate) mod r#box;\n");
        dir.write("src/box.rs", "pub fn inside() {}\n");
        assert_same(&dir.path, &dir.path.join("src/lib.rs"), &[]);
    }

    #[test]
    fn inline_raw_ident_directory() {
        let dir = TempDir::new("diff-raw-inline");
        dir.write("src/lib.rs", "mod r#box {\n    mod y;\n}\n");
        dir.write("src/box/y.rs", "pub fn y() {}\n");
        assert_same(&dir.path, &dir.path.join("src/lib.rs"), &[]);
    }

    #[test]
    fn depinfo_cfg_any_false() {
        let dir = TempDir::new("diff-cfg-any");
        dir.write("src/lib.rs", "#[cfg(any())]\nmod gone;\n");
        assert_same(&dir.path, &dir.path.join("src/lib.rs"), &[]);
    }

    #[test]
    fn depinfo_cfg_feature_enabled() {
        let dir = TempDir::new("diff-cfg-on");
        dir.write("src/lib.rs", "#[cfg(feature = \"x\")]\nmod a;\n");
        dir.write("src/a.rs", "pub fn a() {}\n");
        assert_same(
            &dir.path,
            &dir.path.join("src/lib.rs"),
            &["feature=\"x\""],
        );
    }

    #[test]
    fn depinfo_cfg_feature_disabled_skips_file() {
        let dir = TempDir::new("diff-cfg-off");
        dir.write("src/lib.rs", "#[cfg(feature = \"x\")]\nmod a;\n");
        assert_same(&dir.path, &dir.path.join("src/lib.rs"), &[]);
    }

    #[test]
    fn missing_module_is_rejected() {
        let dir = TempDir::new("diff-missing");
        dir.write("src/lib.rs", "mod missing;\n");
        assert_both_reject(&dir.path, &dir.path.join("src/lib.rs"), &[]);
    }

    #[test]
    fn depinfo_path_attribute() {
        let dir = TempDir::new("diff-path-attr");
        dir.write("src/lib.rs", "#[path = \"alt/x.rs\"]\nmod x;\n");
        dir.write("src/alt/x.rs", "mod y;\n");
        dir.write("src/alt/y.rs", "pub fn y() {}\n");
        assert_same(&dir.path, &dir.path.join("src/lib.rs"), &[]);
    }

    #[test]
    fn depinfo_inline_nested() {
        let dir = TempDir::new("diff-inline");
        dir.write("src/lib.rs", "mod m {\n    mod n;\n}\n");
        dir.write("src/m/n.rs", "pub fn n() {}\n");
        assert_same(&dir.path, &dir.path.join("src/lib.rs"), &[]);
    }

    #[test]
    fn depinfo_non_literal_path_rejected() {
        let dir = TempDir::new("diff-path-literal");
        dir.write(
            "src/lib.rs",
            "#[path = concat!(\"a\", \".rs\")]\nmod x;\n",
        );
        assert_both_reject(&dir.path, &dir.path.join("src/lib.rs"), &[]);
    }
}
