use serde_json::Value;

const FIELDS: &[&str] = &[
    "event", "repo", "title", "url", "ref", "actor", "summary", "raw",
];

fn parts(mut text: &str, mut emit: impl FnMut(bool, &str)) -> Option<()> {
    while let Some((before, rest)) = text.split_once("{{") {
        if before.contains("}}") {
            return None;
        }
        emit(false, before);
        let (key, tail) = rest.split_once("}}")?;
        let key = key.trim();
        if !FIELDS.contains(&key) {
            return None;
        }
        emit(true, key);
        text = tail;
    }
    if text.contains("}}") {
        return None;
    }
    emit(false, text);
    Some(())
}

pub(super) fn valid(text: &str) -> bool {
    parts(text, |_, _| {}).is_some()
}

pub fn event_name<'a>(header: Option<&'a str>, data: &'a Value) -> &'a str {
    header
        .or_else(|| {
            ["/event", "/event_type", "/object_kind"]
                .iter()
                .find_map(|p| data.pointer(p)?.as_str())
        })
        .unwrap_or("generic")
}

/// A single pass over the administrator's template. Values inserted from a
/// payload are text and never parsed again as placeholders.
pub fn render(template: &str, event: &str, data: &Value) -> Option<String> {
    let raw = std::cell::LazyCell::new(|| data.to_string().chars().take(1024).collect::<String>());
    const BYTE_LIMIT: usize = 16 * 1024;
    let mut output = String::new();
    let mut append = |value: &str| {
        let end =
            value.floor_char_boundary(BYTE_LIMIT.saturating_sub(output.len()).min(value.len()));
        output.push_str(&value[..end]);
    };
    parts(template, |field, s| {
        if !field {
            append(s);
            return;
        }
        let paths: &[&str] = match s {
            "repo" => &[
                "/repository/full_name",
                "/project/path_with_namespace",
                "/repo",
            ],
            "title" => &[
                "/pull_request/title",
                "/issue/title",
                "/workflow_run/display_title",
                "/object_attributes/title",
                "/title",
            ],
            "url" => &[
                "/pull_request/html_url",
                "/issue/html_url",
                "/workflow_run/html_url",
                "/object_attributes/url",
                "/url",
            ],
            "ref" => &[
                "/ref",
                "/workflow_run/head_branch",
                "/object_attributes/source_branch",
            ],
            "actor" => &[
                "/sender/login",
                "/user/username",
                "/user_username",
                "/actor",
            ],
            "summary" => &["/summary", "/action", "/object_attributes/action"],
            _ => &[],
        };
        let value = match s {
            "event" => event.chars().take(256).collect(),
            _ => match paths.iter().find_map(|p| data.pointer(p)?.as_str()) {
                Some(value) => value.chars().take(1024).collect(),
                None if matches!(s, "raw" | "summary") => raw.clone(),
                _ => String::new(),
            },
        };
        append(&crate::worker::display_body(&value));
    })?;
    Some(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn provider_values_are_substituted_once() {
        let gh = json!({"repository":{"full_name":"acme/app"},"pull_request":{"title":"{{actor}}","html_url":"link"},"sender":{"login":"alice"}});
        assert_eq!(
            render(
                "{{event}} {{repo}} {{title}} {{url}} {{actor}}",
                "pull_request",
                &gh
            )
            .as_deref(),
            Some("pull_request acme/app {{actor}} link alice")
        );
        let gl = json!({"object_kind":"merge_request","project":{"path_with_namespace":"acme/lab"},"object_attributes":{"title":"test","source_branch":"topic"},"user":{"username":"alice"}});
        assert_eq!(
            render(
                "{{event}} {{repo}} {{ref}} {{actor}}",
                event_name(None, &gl),
                &gl
            )
            .as_deref(),
            Some("merge_request acme/lab topic alice")
        );
        let generic = json!({"repo":"here","summary":"done","title":"report","event":"finished"});
        assert_eq!(
            render(
                "{{event}} {{repo}} {{title}} {{summary}}",
                event_name(None, &generic),
                &generic
            )
            .as_deref(),
            Some("finished here report done")
        );
        assert!(render("{{secret_env}}", "test", &generic).is_none());
        let big = json!({"x":"界".repeat(10000)});
        assert_eq!(
            render("{{summary}}", "test", &big)
                .expect("raw fallback")
                .chars()
                .count(),
            1024
        );
    }
}
