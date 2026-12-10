use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

const CONFIG_SOURCES: &[&str] = &["src/server/config.rs", "src/lib.rs"];
const REFERENCE_MD: &str = "website/docs/user-guide/configuration.md";
const ENV_EXAMPLE: &str = "deploy/systemd/pylon.env.example";

pub fn run(repo_root: &Path) -> Result<(), String> {
    let mut config_src = String::new();
    for path in CONFIG_SOURCES {
        config_src.push_str(&read_file(repo_root, path)?);
        config_src.push('\n');
    }
    let reference_md = read_file(repo_root, REFERENCE_MD)?;
    let env_example = read_file(repo_root, ENV_EXAMPLE)?;

    let ref_vars = extract_reference_vars(&reference_md);
    let assign_vars = extract_env_example_vars(&env_example);
    let assign_set: BTreeSet<&str> = assign_vars.iter().map(String::as_str).collect();

    let missing_from_example: Vec<&str> = ref_vars
        .iter()
        .map(String::as_str)
        .filter(|v| !assign_set.contains(v))
        .collect();
    if !missing_from_example.is_empty() {
        return Err(format!(
            "missing from {ENV_EXAMPLE}: {}",
            missing_from_example.join(" ")
        ));
    }

    let unknown_in_config: Vec<&str> = assign_vars
        .iter()
        .map(String::as_str)
        .filter(|v| !contains_identifier(&config_src, v))
        .collect();
    if !unknown_in_config.is_empty() {
        return Err(format!(
            "assigned in {ENV_EXAMPLE} but absent from {:?}: {}",
            CONFIG_SOURCES,
            unknown_in_config.join(" ")
        ));
    }

    let duplicates = find_duplicates(&assign_vars);
    if !duplicates.is_empty() {
        return Err(format!(
            "assigned more than once in {ENV_EXAMPLE}: {}",
            duplicates.join(" ")
        ));
    }

    validate_active_lines(&env_example)?;

    println!(
        "OK: {} reference variables all documented, {} assignment lines resolve against config sources, none duplicated, active lines valid",
        ref_vars.len(),
        assign_vars.len(),
    );
    Ok(())
}

fn read_file(root: &Path, rel: &str) -> Result<String, String> {
    fs::read_to_string(root.join(rel)).map_err(|e| format!("failed to read {rel}: {e}"))
}

fn extract_reference_vars(md: &str) -> BTreeSet<String> {
    let mut vars = BTreeSet::new();
    for line in md.lines() {
        if let Some(rest) = line.strip_prefix("| `") {
            if let Some(end) = rest.find('`') {
                let candidate = &rest[..end];
                if is_pylon_env_var(candidate) {
                    vars.insert(candidate.to_string());
                }
            }
        }
    }
    vars
}

fn extract_env_example_vars(content: &str) -> Vec<String> {
    let mut vars = Vec::new();
    for line in content.lines() {
        let stripped = line.strip_prefix('#').unwrap_or(line);
        if let Some((key, _)) = stripped.split_once('=') {
            if is_pylon_env_var(key) {
                vars.push(key.to_string());
            }
        }
    }
    vars
}

fn is_pylon_env_var(s: &str) -> bool {
    let Some(suffix) = s.strip_prefix("PYLON_") else {
        return false;
    };
    !suffix.is_empty()
        && suffix
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

fn contains_identifier(haystack: &str, ident: &str) -> bool {
    let bytes = haystack.as_bytes();
    let mut start = 0;
    while let Some(pos) = haystack[start..].find(ident) {
        let abs = start + pos;
        let end = abs + ident.len();
        let left_ok = abs == 0 || !is_ident_byte(bytes[abs - 1]);
        let right_ok = end == bytes.len() || !is_ident_byte(bytes[end]);
        if left_ok && right_ok {
            return true;
        }
        start = abs + 1;
    }
    false
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn find_duplicates(vars: &[String]) -> Vec<&str> {
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for v in vars {
        *counts.entry(v.as_str()).or_insert(0) += 1;
    }
    counts
        .into_iter()
        .filter_map(|(k, c)| (c > 1).then_some(k))
        .collect()
}

fn validate_active_lines(content: &str) -> Result<(), String> {
    for (idx, raw_line) in content.lines().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, _val)) = line.split_once('=') else {
            return Err(format!(
                "{ENV_EXAMPLE}:{} is not a valid KEY=VALUE assignment: {raw_line}",
                idx + 1
            ));
        };
        if key.is_empty()
            || !key
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        {
            return Err(format!(
                "{ENV_EXAMPLE}:{} has invalid variable name: {key}",
                idx + 1
            ));
        }
    }
    Ok(())
}
