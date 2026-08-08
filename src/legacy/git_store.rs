use regex::Regex;
use serde::Deserialize;
use serde::Serialize;
use url::Url;

#[derive(Debug, Clone)]
pub struct ArchivedDocument {
    pub url: Url,
    pub title: Option<String>,
    pub markdown: String,
    pub links: Vec<Url>,
}

pub fn render_document(title: Option<&str>, url: &Url, body: &str) -> String {
    let mut rendered = String::new();
    rendered.push_str("---\n");
    rendered.push_str("source_url: \"");
    rendered.push_str(url.as_str());
    rendered.push_str("\"\n");
    if let Some(title) = title {
        rendered.push_str("title: \"");
        rendered.push_str(&escape_frontmatter_value(title));
        rendered.push_str("\"\n");
    }
    rendered.push_str("---\n\n");
    rendered.push_str(body);
    if !body.ends_with('\n') {
        rendered.push('\n');
    }
    rendered
}

pub fn parse_document(raw: &str) -> Option<ArchivedDocument> {
    let (frontmatter, body) = split_frontmatter(raw)?;
    let mut source_url = None;
    let mut title = None;
    for line in frontmatter.lines() {
        let line = line.trim();
        if let Some(rest) = line.strip_prefix("source_url:") {
            source_url = parse_quoted(rest.trim());
        } else if let Some(rest) = line.strip_prefix("title:") {
            title = parse_quoted(rest.trim());
        }
    }
    let url = Url::parse(source_url?.as_str()).ok()?;
    let links = extract_links(body, &url);
    let title = title.or_else(|| first_heading(body));
    Some(ArchivedDocument {
        url,
        title,
        markdown: body.to_string(),
        links,
    })
}

fn split_frontmatter(raw: &str) -> Option<(&str, &str)> {
    let mut lines = raw.lines();
    if lines.next()?.trim() != "---" {
        return None;
    }

    let mut frontmatter_end = None;
    let mut offset = 0usize;
    for (index, line) in raw.lines().enumerate().skip(1) {
        offset += line.len() + 1;
        if line.trim() == "---" {
            frontmatter_end = Some(offset);
            break;
        }
        if index > 1024 {
            break;
        }
    }

    let end = frontmatter_end?;
    let body = raw[end..].trim_start_matches(['\n', '\r']).trim_start();
    let frontmatter = raw.split_once("---\n")?.1.split_once("\n---\n")?.0;
    Some((frontmatter, body))
}

fn parse_quoted(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let stripped = trimmed.strip_prefix('"')?.strip_suffix('"')?;
    Some(stripped.replace("\\\"", "\"").replace("\\\\", "\\"))
}

fn escape_frontmatter_value(raw: &str) -> String {
    raw.replace('\\', "\\\\").replace('"', "\\\"")
}

fn first_heading(body: &str) -> Option<String> {
    body.lines().map(str::trim).find_map(|line| {
        line.strip_prefix("# ")
            .map(|title| title.trim().to_string())
    })
}

fn extract_links(markdown: &str, base: &Url) -> Vec<Url> {
    let link_regex = Regex::new(r"\[[^\]]+\]\(([^\)\s]+)\)").expect("valid regex");
    let mut links = Vec::new();
    for captures in link_regex.captures_iter(markdown) {
        if let Some(raw) = captures.get(1) {
            let raw = raw.as_str().trim_matches('"');
            if let Ok(link) = base.join(raw) {
                links.push(link);
            }
        }
    }
    links.sort();
    links.dedup();
    links
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DocumentSnapshot {
    pub url: Url,
    pub title: Option<String>,
    pub markdown: String,
    pub links: Vec<Url>,
}
