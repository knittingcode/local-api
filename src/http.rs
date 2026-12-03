use crate::{
    config::{self, Paths},
    contract::Fields,
    supervisor::{Call, Entry, Outcome, Registry},
    wire,
};
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
    response::{
        IntoResponse, Response,
        sse::{Event, Sse},
    },
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    convert::Infallible,
    sync::Arc,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::{
    sync::{Semaphore, broadcast, oneshot},
    time::{interval, timeout},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const REQUEST_BODY_LIMIT: usize = 128 * 1024;
const MAX_TARGET: usize = 4096;

#[derive(Clone)]
pub struct Http {
    pub paths: Paths,
    pub registry: Registry,
    pub port: u16,
    pub budget: Duration,
    pub stop: CancellationToken,
    pub ingress: Arc<Semaphore>,
    pub subscribers: Arc<Semaphore>,
}

impl Http {
    pub fn router(self) -> Router {
        Router::new().fallback(dispatch).with_state(self)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Grant {
    Read,
    Write,
}

fn grant(paths: &Paths, token: &[u8; 32]) -> Option<Grant> {
    let read = config::token_digest(&paths.config.join("read.token")).ok();
    let write = config::token_digest(&paths.config.join("write.token")).ok();
    let matches_read = read.is_some_and(|digest| bool::from(digest.ct_eq(token)));
    let matches_write = write.is_some_and(|digest| bool::from(digest.ct_eq(token)));
    match (matches_read, matches_write) {
        (true, false) => Some(Grant::Read),
        (false, true) => Some(Grant::Write),
        _ => None,
    }
}

fn one_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let all = headers.get_all(name);
    let mut values = all.iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

fn token(headers: &HeaderMap) -> Option<[u8; 32]> {
    let value = one_header(headers, "authorization")?.strip_prefix("Bearer ")?;
    (value.len() == 64).then(|| Sha256::digest(value.as_bytes()).into())
}

fn valid_authority(headers: &HeaderMap, port: u16) -> bool {
    one_header(headers, "host") == Some(format!("127.0.0.1:{port}").as_str())
        && ![
            "origin",
            "forwarded",
            "x-forwarded-host",
            "x-forwarded-for",
            "x-forwarded-proto",
            "x-forwarded-port",
            "x-real-ip",
            "proxy-authorization",
        ]
        .iter()
        .any(|name| headers.contains_key(*name))
        && (!headers.contains_key("sec-fetch-site")
            || one_header(headers, "sec-fetch-site") == Some("none"))
}

fn error(code: u16) -> Response {
    problem(code, Uuid::new_v4())
}

fn problem(code: u16, correlation: Uuid) -> Response {
    let status = StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut response = (
        status,
        Json(json!({
            "type":"about:blank",
            "title":status.canonical_reason().unwrap_or("Request failed"),
            "status":code,
            "instance":format!("urn:uuid:{correlation}"),
        })),
    )
        .into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/problem+json"),
    );
    if code == 401 {
        response.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            axum::http::HeaderValue::from_static("Bearer"),
        );
    }
    response
}

async fn dispatch(State(state): State<Http>, request: Request) -> Response {
    let Ok(_permit) = state.ingress.try_acquire() else {
        return error(503);
    };
    let mut response = handle(&state, request).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    response.headers_mut().insert(
        "x-content-type-options",
        axum::http::HeaderValue::from_static("nosniff"),
    );
    response
}

async fn handle(state: &Http, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    if parts.uri.scheme().is_some()
        || parts.uri.authority().is_some()
        || !valid_authority(&parts.headers, state.port)
    {
        return error(400);
    }
    let raw = parts.uri.path();
    if raw.len() + parts.uri.query().map_or(0, str::len) > MAX_TARGET {
        return error(414);
    }
    let method = parts.method.as_str();
    if raw == "/health" && method == "GET" {
        return Json(json!({"status":"ok"})).into_response();
    }
    let Some((token, access)) = token(&parts.headers)
        .and_then(|token| grant(&state.paths, &token).map(|grant| (token, grant)))
    else {
        return error(401);
    };
    if state.stop.is_cancelled() {
        return error(503);
    }
    if method == "GET" {
        match raw {
            "/api/v1/system/status" => {
                let entries = state.registry.read().unwrap();
                return Json(json!({"status":"ready","version":env!("CARGO_PKG_VERSION"),"plugins":entries.len()})).into_response();
            }
            "/api/v1/plugins" => {
                let entries: Vec<_> = state
                    .registry
                    .read()
                    .unwrap()
                    .values()
                    .map(|entry| entry.status())
                    .collect();
                return Json(json!(entries)).into_response();
            }
            "/api/v1/events" => {
                return events(state, &parts.headers, parts.uri.query(), token, access);
            }
            _ => {}
        }
    }

    let Some(segments) = path(raw) else {
        return error(400);
    };
    let (id, version, remaining) = match segments.as_slice() {
        [api, version, plugins, id, rest @ ..] if api == "api" && plugins == "plugins" => {
            (id, Some(version.as_str()), rest)
        }
        [id, rest @ ..] if !matches!(id.as_str(), "api" | "health") => (id, None, rest),
        _ => return error(404),
    };
    let Some(entry) = entry(state, id) else {
        return error(404);
    };
    if method == "GET" && version == Some("v1") && remaining.is_empty() {
        let mut status = entry.status();
        if let Some(plugin) = &entry.plugin {
            status["openapi"] = plugin.openapi.clone();
        }
        return Json(status).into_response();
    }
    let Some(plugin) = &entry.plugin else {
        return error(404);
    };
    let mounted = match version {
        Some(version) => plugin.mount.split('/').nth(2) == Some(version),
        None => entry.approval.alias,
    };
    if !mounted {
        return error(404);
    }
    let route = plugin.routes.iter().find_map(|route| {
        (route.method == method)
            .then(|| route.capture(remaining))
            .flatten()
            .map(|fields| (route, fields))
    });
    let Some((route, path)) = route else {
        return error(404);
    };
    if !entry.approval.approved_scopes.contains(&route.scope)
        || (method != "GET" && access != Grant::Write)
    {
        return error(403);
    }
    let Some(query) = query(parts.uri.query()) else {
        return error(400);
    };
    if !route.valid_parameters(&path, &query) {
        return error(400);
    }
    let deadline = Instant::now() + state.budget;
    let bytes = match timeout(state.budget, to_bytes(body, REQUEST_BODY_LIMIT)).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => return error(413),
        Err(_) => return error(408),
    };
    let value = if bytes.is_empty() {
        if route.body.as_ref().is_some_and(|(required, _)| *required) {
            return error(400);
        }
        None
    } else {
        let Some((_, schema)) = &route.body else {
            return error(400);
        };
        let media =
            one_header(&parts.headers, "content-type").and_then(|value| value.split(';').next());
        if media.is_none_or(|value| !value.trim().eq_ignore_ascii_case("application/json"))
            || parts.headers.contains_key(header::CONTENT_ENCODING)
        {
            return error(415);
        }
        let Ok(value) = wire::parse(&bytes, true) else {
            return error(400);
        };
        if !schema.is_valid(&value) {
            return error(400);
        }
        Some(value)
    };
    let duration = deadline.saturating_duration_since(Instant::now());
    if duration.is_zero() {
        return error(504);
    }
    if grant(&state.paths, &token) != Some(access) {
        return error(401);
    }
    let (reply, result) = oneshot::channel();
    {
        let state = entry.state.read().unwrap();
        let Some(session) = &state.session else {
            return error(503);
        };
        if !session.operations.contains(&route.id) || session.closed.is_cancelled() {
            return error(503);
        }
        if session
            .calls
            .try_send(Call {
                route: Arc::clone(route),
                path,
                query,
                body: value,
                deadline,
                reply,
            })
            .is_err()
        {
            return error(503);
        }
    }
    let correlation = Uuid::new_v4();
    let response = match timeout(duration, result).await {
        Ok(Ok(Outcome::Response(code, body))) => {
            let code = StatusCode::from_u16(code).expect("validated response status");
            match body {
                Some(value) => (code, Json(value)).into_response(),
                None => (code, Body::empty()).into_response(),
            }
        }
        Ok(Ok(Outcome::Error(code))) => problem(code, correlation),
        Ok(Err(_)) => problem(502, correlation),
        Err(_) => problem(504, correlation),
    };
    tracing::info!(%correlation, plugin = id, operation = route.id,
        status = response.status().as_u16(), elapsed_ms = state.budget.saturating_sub(deadline.saturating_duration_since(Instant::now())).as_millis() as u64,
        "plugin invocation completed");
    response
}

fn entry(state: &Http, id: &str) -> Option<Arc<Entry>> {
    state.registry.read().unwrap().get(id).cloned()
}

fn events(
    state: &Http,
    headers: &HeaderMap,
    raw_query: Option<&str>,
    token: [u8; 32],
    access: Grant,
) -> Response {
    if headers.contains_key("last-event-id") {
        return error(400);
    }
    let Some(query) = query(raw_query).filter(|query| query.len() == 1) else {
        return error(400);
    };
    let Some((id, topic)) = query.get("topic").and_then(|topic| topic.split_once('/')) else {
        return error(400);
    };
    let Some(entry) = entry(state, id) else {
        return error(404);
    };
    let Some(spec) = entry
        .plugin
        .as_ref()
        .and_then(|plugin| plugin.events.get(topic))
    else {
        return error(404);
    };
    if !entry.approval.approved_scopes.contains(&spec.scope) {
        return error(403);
    }
    let Ok(permit) = Arc::clone(&state.subscribers).try_acquire_owned() else {
        return error(503);
    };
    let (mut receiver, closed) = {
        let lifecycle = entry.state.read().unwrap();
        let Some(session) = lifecycle
            .session
            .as_ref()
            .filter(|session| session.topics.contains(topic))
        else {
            return error(503);
        };
        (session.events.subscribe(), session.closed.clone())
    };
    let stop = state.stop.clone();
    let paths = state.paths.clone();
    let topic = topic.to_owned();
    let public = format!("{id}/{topic}");
    let stream = async_stream::stream! {
        let _permit = permit;
        let mut heartbeat = interval(Duration::from_secs(15));
        let mut check = interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                _ = closed.cancelled() => break,
                _ = check.tick() => {
                    if grant(&paths, &token) != Some(access) { break; }
                },
                _ = heartbeat.tick() => {
                    yield Ok::<_, Infallible>(Event::default().comment("heartbeat"));
                },
                event = receiver.recv() => {
                    match event {
                        Ok(event) if event.topic == topic => {
                            if grant(&paths, &token) != Some(access) || closed.is_cancelled() { break; }
                            yield Ok(Event::default().event(&public).data(event.data.to_string()));
                        }
                        Ok(_) => {}
                        Err(broadcast::error::RecvError::Lagged(_) | broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        }
    };
    Sse::new(stream).into_response()
}

fn path(raw: &str) -> Option<Vec<String>> {
    raw.strip_prefix('/')?
        .split('/')
        .map(|segment| {
            let decoded = decode(segment, false)?;
            (!decoded.is_empty()
                && decoded != "."
                && decoded != ".."
                && !decoded.contains(['/', '\\']))
            .then_some(decoded)
        })
        .collect()
}

fn query(raw: Option<&str>) -> Option<Fields> {
    let mut values = Fields::new();
    if let Some(raw) = raw.filter(|raw| !raw.is_empty()) {
        for pair in raw.split('&') {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            let key = decode(name, true)?;
            if key.is_empty() || values.insert(key, decode(value, true)?).is_some() {
                return None;
            }
        }
    }
    Some(values)
}

fn decode(input: &str, form: bool) -> Option<String> {
    let mut result = Vec::with_capacity(input.len());
    let mut bytes = input.bytes();
    while let Some(byte) = bytes.next() {
        let byte = match byte {
            b'%' => {
                (char::from(bytes.next()?).to_digit(16)? * 16
                    + char::from(bytes.next()?).to_digit(16)?) as u8
            }
            b'+' if form => b' ',
            other => other,
        };
        if byte.is_ascii_control() {
            return None;
        }
        result.push(byte);
    }
    String::from_utf8(result).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_ambiguous_decoding() {
        for value in ["/x/%2F", "/%2e%2e", "/x//y", "/x/%zz", "/x/%5c"] {
            assert!(path(value).is_none());
        }
        assert_eq!(path("/%252f").unwrap(), ["%2f"]);
        assert!(query(Some("x=1&%78=2")).is_none());
        assert_eq!(query(Some("x=a+b")).unwrap()["x"], "a b");
    }
}
