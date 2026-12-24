use anyhow::{Context, Result, ensure};
use regex::Regex;
use serde::Deserialize;
use std::path::{Path, PathBuf};
use url::Url;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rewrite {
    pub regex: String,
    pub replacement: String,
}

#[derive(Debug, Clone)]
pub struct MappingDefaults {
    pub canonical_replacement: &'static str,
    pub naming_regex: &'static str,
    pub naming_replacement: &'static str,
}

#[derive(Debug, Clone)]
pub struct Mapping {
    selector: Regex,
    canonical_replacement: String,
    naming: Regex,
    naming_replacement: String,
}

impl Mapping {
    pub fn new(
        selector: &str,
        canonical: Option<&str>,
        naming: Option<&Rewrite>,
        defaults: MappingDefaults,
    ) -> Result<Self> {
        let selector = Regex::new(selector).context("invalid platform match regex")?;
        let canonical_replacement = canonical.unwrap_or(defaults.canonical_replacement);
        let (naming_regex, naming_replacement) = match naming {
            Some(rule) => (rule.regex.as_str(), rule.replacement.as_str()),
            None => (defaults.naming_regex, defaults.naming_replacement),
        };
        let naming = Regex::new(naming_regex).context("invalid naming regex")?;
        validate_replacement(&selector, canonical_replacement)?;
        validate_replacement(&naming, naming_replacement)?;
        ensure!(
            naming_replacement.ends_with(".md"),
            "naming replacement {naming_replacement:?} must end with a literal lowercase .md"
        );
        Ok(Self {
            selector,
            canonical_replacement: canonical_replacement.into(),
            naming,
            naming_replacement: naming_replacement.into(),
        })
    }

    pub(crate) fn selector(&self) -> &str {
        self.selector.as_str()
    }

    fn canonical_once(&self, url: &Url) -> Result<Url> {
        let rendered = rewrite(&self.selector, &self.canonical_replacement, url.as_str())?;
        let canonical = Url::parse(&rendered).context("canonical replacement is not a URL")?;
        ensure!(
            matches!(canonical.scheme(), "http" | "https") && canonical.host_str().is_some(),
            "canonical URL must be HTTP(S)"
        );
        Ok(canonical)
    }

    pub fn canonicalize(&self, url: &Url) -> Result<Url> {
        let canonical = self.canonical_once(url)?;
        ensure!(
            self.canonical_once(&canonical)? == canonical,
            "canonicalization is not idempotent for {url}"
        );
        Ok(canonical)
    }

    pub fn archive_path(&self, root: &str, canonical: &Url) -> Result<PathBuf> {
        let rendered = rewrite(&self.naming, &self.naming_replacement, canonical.as_str())?;
        validate_relative(root)?;
        validate_relative(&rendered)?;
        Ok(Path::new(root).join(escape_path(&rendered)))
    }
}

fn rewrite(regex: &Regex, replacement: &str, input: &str) -> Result<String> {
    let captures = regex
        .captures(input)
        .with_context(|| format!("URL does not match rewrite rule: {input}"))?;
    ensure!(
        &captures[0] == input,
        "rewrite regex must match the entire URL: {input}"
    );
    let mut output = String::new();
    captures.expand(replacement, &mut output);
    Ok(output)
}

// The regex crate silently expands unknown captures to empty strings; reject typos.
fn validate_replacement(regex: &Regex, replacement: &str) -> Result<()> {
    let references = Regex::new(r"\$(?:\{([^}]*)\}|([A-Za-z0-9_]+)|\$)")?;
    let names: Vec<_> = regex.capture_names().flatten().collect();
    for capture in references.captures_iter(replacement) {
        let Some(name) = capture.get(1).or_else(|| capture.get(2)) else {
            continue;
        };
        let name = name.as_str();
        ensure!(!name.is_empty(), "empty replacement capture");
        ensure!(
            name.parse::<usize>().map_or_else(
                |_| names.contains(&name),
                |index| index < regex.captures_len()
            ),
            "unknown replacement capture: {name}"
        );
    }
    Ok(())
}

fn validate_relative(path: &str) -> Result<()> {
    ensure!(
        !path.contains('\\') && path.as_bytes().get(1) != Some(&b':'),
        "backslashes and drive paths are not allowed"
    );
    ensure!(
        path.split('/').all(|part| !matches!(part, "" | "." | "..")),
        "archive path contains empty or traversal components"
    );
    Ok(())
}

fn escape_path(path: &str) -> String {
    let mut result = String::new();
    for ch in path.chars() {
        if ch.is_control() || matches!(ch, '%' | ':' | '*' | '?' | '"' | '<' | '>' | '|') {
            let mut bytes = [0; 4];
            for byte in ch.encode_utf8(&mut bytes).bytes() {
                result.push_str(&format!("%{byte:02X}"));
            }
        } else {
            result.push(ch);
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backends::{PadBackend, etherpad::EtherpadBackend};

    fn defaults() -> MappingDefaults {
        EtherpadBackend::new().mapping_defaults()
    }
    const SELECTOR: &str =
        r"^(?P<origin>https://pads\.invalid)/p/(?P<pad>[^/?#]+)(?:/export/etherpad)?(?:[?#].*)?$";

    #[test]
    fn aliases_canonicalize_idempotently_and_names_remain_readable() -> Result<()> {
        let mapping = Mapping::new(SELECTOR, Some("${origin}/p/${pad}"), None, defaults())?;
        let canonical = Url::parse("https://pads.invalid/p/KoMa_82.test")?;
        for source in [
            canonical.as_str(),
            "https://pads.invalid/p/KoMa_82.test#section",
            "https://pads.invalid/p/KoMa_82.test/export/etherpad?x=1",
        ] {
            assert_eq!(mapping.canonicalize(&Url::parse(source)?)?, canonical);
        }
        assert_eq!(
            mapping.archive_path("pads", &canonical)?,
            PathBuf::from("pads/p/KoMa_82.test.md")
        );
        let custom = Rewrite {
            regex: r"^https://pads\.invalid/p/(?P<pad>[^/?#]+)$".into(),
            replacement: "notes/${pad}.md".into(),
        };
        let mapping = Mapping::new(
            SELECTOR,
            Some("${origin}/p/${pad}"),
            Some(&custom),
            defaults(),
        )?;
        assert_eq!(
            mapping.archive_path("pads", &canonical)?,
            PathBuf::from("pads/notes/KoMa_82.test.md")
        );
        assert_eq!(escape_path("Übung_a.b%:*"), "Übung_a.b%25%3A%2A");
        Ok(())
    }

    #[test]
    fn invalid_rules_and_paths_fail() -> Result<()> {
        for replacement in ["${pad}.txt", "${pad}.MD", "${pad}"] {
            let naming = Rewrite {
                regex: SELECTOR.into(),
                replacement: replacement.into(),
            };
            let error = Mapping::new(SELECTOR, None, Some(&naming), defaults()).unwrap_err();
            assert!(error.to_string().contains(".md"), "{error:#}");
        }
        for invalid in ["$typo", "${origin}/p/${}"] {
            assert!(Mapping::new(SELECTOR, Some(invalid), None, defaults()).is_err());
        }
        let url = Url::parse("https://pads.invalid/p/a")?;
        for rule in ["${origin}/p/${pad}x", "https://elsewhere.invalid/p/${pad}"] {
            let mapping = Mapping::new(SELECTOR, Some(rule), None, defaults())?;
            assert!(mapping.canonicalize(&url).is_err(), "{rule}");
        }
        assert_ne!(escape_path("a:b"), escape_path("a%3Ab"));
        for path in [
            "",
            "/absolute",
            "../escape",
            "a/../escape",
            "a//b",
            "a/./b",
            "C:/escape",
            r"a\b",
        ] {
            assert!(validate_relative(path).is_err(), "{path}");
        }
        Ok(())
    }
}
