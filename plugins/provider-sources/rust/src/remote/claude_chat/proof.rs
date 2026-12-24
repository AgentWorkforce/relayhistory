//! Explicit manual parity oracle. Never used for production acquisition.
use super::*;

pub(crate) fn visible(app: &Path, org: &str, uuid: &str) -> Result<Vec<(String, String)>> {
    let rows = leveldb::read(&app.join("IndexedDB/https_claude.ai_0.indexeddb.leveldb"))?;
    let suffix: Vec<_> = "react-query-cache"
        .encode_utf16()
        .flat_map(u16::to_be_bytes)
        .collect();
    for key in rows
        .keys()
        .filter(|key| prefix::Prefix::read(key).is_some_and(|p| p.named(key, &suffix)))
    {
        let root = data_record(app, &rows, key)?;
        let Some(queries) = root
            .pointer("/clientState/queries")
            .and_then(Value::as_array)
        else {
            continue;
        };
        for query in queries {
            let Some(key) = query_key(query, "hub_transcript", org) else {
                continue;
            };
            if key
                .get(2)
                .and_then(|v| v.get("uuid"))
                .and_then(Value::as_str)
                != Some(uuid)
            {
                continue;
            }
            let transcript = query
                .pointer("/state/data")
                .context("oracle transcript absent")?;
            ensure!(
                transcript
                    .pointer("/historyWindow/mode")
                    .and_then(Value::as_str)
                    == Some("full"),
                "manual oracle has only a partial visible window"
            );
            let messages = transcript
                .get("messages")
                .and_then(Value::as_array)
                .context("oracle messages absent")?;
            let mut out = Vec::new();
            for message in messages {
                let role = match message.get("sender").and_then(Value::as_str) {
                    Some("human") => "user",
                    Some("assistant") => "assistant",
                    _ => continue,
                };
                let text = message
                    .get("content")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(|v| v.get("text").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join("");
                if !text.is_empty() {
                    out.push((role.into(), text));
                }
            }
            ensure!(!out.is_empty(), "manual oracle has no visible text turns");
            return Ok(out);
        }
    }
    anyhow::bail!("manual oracle has no full visible transcript for requested Chat")
}

pub(crate) fn verify(
    expected: &[(String, String)],
    observed: Vec<(String, String)>,
) -> Result<usize> {
    let mut groups: Vec<(String, String)> = Vec::new();
    for (role, text) in observed {
        if text.is_empty() {
            continue;
        }
        if role == "assistant" && groups.last().is_some_and(|(last, _)| last == &role) {
            let last = groups.last_mut().context("missing assistant group")?;
            last.1.push_str(&text);
        } else {
            groups.push((role, text));
        }
    }
    let compact = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut cursor = 0;
    for (index, (role, text)) in expected.iter().enumerate() {
        let text = compact(text);
        if role == "assistant" {
            // Native containers may insert synthetic user/control inputs inside
            // one visible assistant turn. The oracle bounds it by the next
            // independently visible human input; every native record is still
            // retained by production acquisition.
            let next_user = expected[index + 1..].iter().find(|(r, _)| r == "user");
            let end = next_user
                .and_then(|(_, next)| {
                    groups[cursor..]
                        .iter()
                        .position(|(r, t)| r == "user" && compact(t).contains(&compact(next)))
                })
                .map(|offset| cursor + offset)
                .unwrap_or(groups.len());
            let actual = groups[cursor..end]
                .iter()
                .filter(|(r, _)| r == role)
                .map(|(_, t)| t.as_str())
                .collect::<Vec<_>>()
                .join("");
            ensure!(compact(&actual).contains(&text),"visible/native parity failed at assistant turn {index}; expected bytes {}; native bytes {}; no chat content logged",text.len(),actual.len());
            cursor = end;
        } else {
            let offset=groups[cursor..].iter().position(|(r,t)|r==role&&compact(t).contains(&text))
                .with_context(||format!("visible/native parity failed at human turn {index}; no chat content logged"))?;
            cursor += offset + 1;
        }
    }
    Ok(expected.len())
}
