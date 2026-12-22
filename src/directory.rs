use std::time::Duration;
use tiktools_provider_sdk::api::discovery::{
    DiscoveryFailure, DiscoveryFailureKind as Kind, LiveRoom,
};

fn failure(kind: Kind) -> DiscoveryFailure {
    DiscoveryFailure {
        kind,
        message: "Unable to load the public live directory".into(),
    }
}

fn check_status(status: u16) -> Result<(), DiscoveryFailure> {
    match status {
        200 => Ok(()),
        429 => Err(failure(Kind::RateLimited)),
        _ => Err(failure(Kind::Refused)),
    }
}

#[test]
fn guest_directory_denials_never_request_credentials() {
    for status in [401, 403] {
        assert!(matches!(
            check_status(status).unwrap_err().kind,
            Kind::Refused
        ));
    }
    assert!(matches!(
        check_status(429).unwrap_err().kind,
        Kind::RateLimited
    ));
    assert!(check_status(200).is_ok());
}

pub(super) async fn browse(
    cookie: &str,
    keyword: &str,
    offset: usize,
) -> Result<Vec<LiveRoom>, DiscoveryFailure> {
    if !cookie.is_empty() || keyword.len() > 256 {
        return Err(failure(Kind::Refused));
    }
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .user_agent("TikTools/1.0 (+https://github.com/RemakeLive/TikTools-app)")
        .timeout(Duration::from_secs(7))
        .build()
        .map_err(|_| failure(Kind::Transport))?;
    let mut response = client
        .get(URL)
        .send()
        .await
        .map_err(|_| failure(Kind::Transport))?;
    check_status(response.status().as_u16())?;
    let mut data = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| failure(Kind::Transport))?
    {
        if data.len() + chunk.len() > 2 * 1024 * 1024 {
            return Err(failure(Kind::InvalidResponse));
        }
        data.extend_from_slice(&chunk);
    }
    let text = std::str::from_utf8(&data).map_err(|_| failure(Kind::InvalidResponse))?;
    select(text, keyword, offset)
}

fn select(text: &str, keyword: &str, offset: usize) -> Result<Vec<LiveRoom>, DiscoveryFailure> {
    let rooms = parse(text).ok_or_else(|| failure(Kind::InvalidResponse))?;
    let needle = keyword.trim().to_lowercase();
    let mut seen = std::collections::HashSet::new();
    Ok(rooms
        .into_iter()
        .filter(|room| {
            seen.insert(room.unique_id.clone())
                && [&room.unique_id, &room.nickname, &room.title]
                    .iter()
                    .any(|s| s.to_lowercase().contains(&needle))
        })
        .skip(offset)
        .take(50)
        .collect())
}
const URL: &str = "https://kick.com/browse";

// The public browse page embeds its first page in Next.js flight data.
// Decode strings and JSON only, never evaluate remote scripts.
fn parse(html: &str) -> Option<Vec<LiveRoom>> {
    use serde_json::Value;
    let mut data = String::new();
    for script in html.split("self.__next_f.push([1,").skip(1) {
        if let Some(Ok(chunk)) = serde_json::Deserializer::from_str(script)
            .into_iter::<String>()
            .next()
        {
            data.push_str(&chunk);
        }
    }
    let start = data.find(r#"{"queryKey":["WebLivestream","get","#)?;
    let query = serde_json::Deserializer::from_str(&data[start..])
        .into_iter::<Value>()
        .next()?
        .ok()?;
    let rows = query
        .pointer("/state/data/pages/0/data/livestreams")?
        .as_array()?;
    let rooms: Vec<_> = rows
        .iter()
        .filter_map(|row| {
            let slug = row.pointer("/channel/slug")?.as_str()?;
            if slug.starts_with('@') {
                return None;
            }
            Some(LiveRoom {
                unique_id: super::login(slug)?,
                room_id: row.get("id")?.as_str()?.to_string(),
                nickname: row
                    .pointer("/channel/username")
                    .and_then(Value::as_str)
                    .unwrap_or(slug)
                    .chars()
                    .take(80)
                    .collect(),
                title: row.get("title")?.as_str()?.chars().take(200).collect(),
                viewers: row.get("viewer_count")?.as_u64()?,
            })
        })
        .collect();
    (rows.is_empty() || !rooms.is_empty()).then_some(rooms)
}

#[test]
fn reads_public_rows_and_filters_without_executing_scripts() {
    let rows = serde_json::json!([
        {"id":"room","title":"Game","channel":{"slug":"demo","username":"Demo"},"viewer_count":4},
        {"id":"bad","title":"Game","channel":{"slug":"a/b"},"viewer_count":9}
    ]);
    let page = serde_json::json!({"queryKey":["WebLivestream","get",""],"state":{"data":{"pages":[{"data":{"livestreams":rows}}]}}});
    let html = format!(
        "self.__next_f.push([1,{}])",
        serde_json::to_string(&page.to_string()).unwrap()
    );
    assert_eq!(select(&html, "GAME", 0).unwrap().len(), 1);
    assert_eq!(select(&html, "demo", 0).unwrap()[0].viewers, 4);
    assert!(select(&html, "", 1).unwrap().is_empty());
    assert!(select("invalid", "", 0).is_err());
}
