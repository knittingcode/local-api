use crate::{
    config::{self, Approval, MAX_DOCUMENT, MAX_EXECUTABLE, Paths},
    wire,
};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};
use uuid::Uuid;

type Schema = jsonschema::Validator;

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub plugin_id: String,
    pub release: String,
    pub wire_versions: Vec<String>,
    executable: String,
    pub contract: ContractFile,
    pub permissions: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ContractFile {
    path: String,
    pub sha256: String,
}

struct Bundle {
    manifest: Manifest,
    manifest_bytes: Vec<u8>,
    contract_bytes: Vec<u8>,
    executable_bytes: Vec<u8>,
}

impl Bundle {
    fn read(path: &Path) -> Result<Self> {
        let manifest_bytes = config::read(
            &config::bundle_file(path, "plugin.json")?,
            MAX_DOCUMENT,
            false,
        )?;
        let value = wire::parse(&manifest_bytes, false)?;
        let schema = serde_json::from_str(include_str!("manifest.schema.json"))?;
        ensure!(
            jsonschema::draft202012::new(&schema)
                .map_err(|_| anyhow::anyhow!("invalid manifest schema"))?
                .is_valid(&value),
            "invalid manifest"
        );
        let manifest: Manifest = serde_json::from_value(value)?;
        semver::Version::parse(&manifest.release).context("invalid plugin release")?;
        ensure!(
            manifest.executable != "plugin.json"
                && manifest.contract.path != "plugin.json"
                && manifest.executable != manifest.contract.path,
            "overlapping bundle artifacts"
        );
        let contract_bytes = config::read(
            &config::bundle_file(path, &manifest.contract.path)?,
            MAX_DOCUMENT,
            false,
        )?;
        ensure!(
            config::digest(&contract_bytes) == manifest.contract.sha256,
            "contract digest mismatch"
        );
        let executable_bytes = config::read(
            &config::bundle_file(path, &manifest.executable)?,
            MAX_EXECUTABLE,
            false,
        )?;
        ensure!(!executable_bytes.is_empty(), "empty worker executable");
        Ok(Self {
            manifest,
            manifest_bytes,
            contract_bytes,
            executable_bytes,
        })
    }
}

pub struct Plugin {
    pub manifest: Manifest,
    pub executable: PathBuf,
    pub mount: String,
    pub routes: Vec<Arc<Route>>,
    pub events: BTreeMap<String, Topic>,
    pub openapi: Value,
}

impl Plugin {
    pub fn load(paths: &Paths, approval: &Approval) -> Result<Self> {
        let directory = approval.directory(paths);
        let bundle = Bundle::read(&directory)?;
        ensure!(
            config::digest(&bundle.manifest_bytes) == approval.manifest_sha256
                && config::digest(&bundle.executable_bytes) == approval.executable_sha256
                && bundle.manifest.plugin_id == approval.id,
            "bundle approval mismatch"
        );
        ensure!(
            approval
                .approved_scopes
                .iter()
                .all(|scope| bundle.manifest.permissions.contains_key(scope)),
            "unknown approved permission"
        );
        Self::compile(&bundle, &directory, approval.alias)
    }

    fn compile(bundle: &Bundle, directory: &Path, alias: bool) -> Result<Self> {
        let mut openapi = wire::parse(&bundle.contract_bytes, false)?;
        let root = object(&openapi)?;
        let version = string(root.get("openapi"))?;
        ensure!(
            version.starts_with("3.1.") && semver::Version::parse(version).is_ok(),
            "expected OpenAPI 3.1"
        );
        ensure!(
            root.get("jsonSchemaDialect")
                .is_none_or(|value| value == DIALECT),
            "unsupported schema dialect"
        );
        ensure!(
            root.get("servers") == Some(&json!([{"url":"/"}])),
            "expected relative server"
        );
        forbidden(root, &["security", "webhooks", "$ref"])?;
        let info = object(root.get("info").context("missing info")?)?;
        ensure!(
            !string(info.get("title"))?.is_empty(),
            "empty contract title"
        );
        let major = semver::Version::parse(string(info.get("version"))?)?.major;
        ensure!(major > 0, "HTTP major must be positive");
        let id = &bundle.manifest.plugin_id;
        ensure!(
            !alias || (major == 1 && !matches!(id.as_str(), "api" | "health")),
            "invalid alias"
        );
        let mount = format!("/api/v{major}/plugins/{id}");
        let mut routes: Vec<Arc<Route>> = Vec::new();
        let mut operation_ids = BTreeSet::new();
        for (path, item) in object(root.get("paths").context("missing paths")?)? {
            let segments = template(path)?;
            let methods = object(item)?;
            ensure!(!methods.is_empty(), "empty path item");
            for (method, operation) in methods {
                ensure!(routes.len() < 128, "too many operations");
                ensure!(
                    matches!(method.as_str(), "get" | "post" | "put" | "patch" | "delete"),
                    "unsupported path item field"
                );
                let route =
                    Route::compile(method, &segments, operation, &openapi, &bundle.manifest)?;
                ensure!(
                    operation_ids.insert(route.id.clone()),
                    "duplicate operation ID"
                );
                ensure!(
                    !routes.iter().any(|other| other.overlaps(&route)),
                    "overlapping route templates"
                );
                routes.push(Arc::new(route));
            }
        }
        let mut events = BTreeMap::new();
        if let Some(topics) = root.get("x-local-api-events") {
            for (topic, item) in object(topics)? {
                ensure!(
                    events.len() < 128
                        && config::valid_id(topic)
                        && topic.rsplit_once(".v").is_some_and(|(_, version)| version
                            .parse::<u32>()
                            .is_ok_and(|v| v > 0)
                            && !version.starts_with('0')),
                    "invalid event topic"
                );
                let fields = object(item)?;
                ensure!(fields.len() == 2, "invalid event declaration");
                let scope = permission(fields.get("scope"), &bundle.manifest)?;
                let schema = schema(
                    fields.get("schema").context("missing event schema")?,
                    &openapi,
                )?;
                events.insert(topic.clone(), Topic { scope, schema });
            }
        }
        openapi["servers"] = json!([{"url": mount}]);
        let executable = directory.join(&bundle.manifest.executable);
        Ok(Self {
            manifest: bundle.manifest.clone(),
            executable,
            mount,
            routes,
            events,
            openapi,
        })
    }
}

pub fn install(
    paths: &Paths,
    source: &Path,
    alias: bool,
    scopes: BTreeSet<String>,
) -> Result<String> {
    let _lock = config::lock(&paths.config.join("settings.lock"))?;
    let bundle = Bundle::read(source)?;
    let approval = Approval {
        id: bundle.manifest.plugin_id.clone(),
        manifest_sha256: config::digest(&bundle.manifest_bytes),
        executable_sha256: config::digest(&bundle.executable_bytes),
        approved_scopes: scopes,
        alias,
        enabled: true,
    };
    if !paths.approvals().join(&approval.id).try_exists()? {
        let installed = fs::read_dir(paths.approvals())?
            .filter_map(std::result::Result::ok)
            .filter(|entry| entry.file_name().to_str().is_some_and(config::valid_id))
            .take(64)
            .count();
        ensure!(installed < 64, "installed plugin limit reached");
    }
    let destination = approval.directory(paths);
    ensure!(
        approval
            .approved_scopes
            .iter()
            .all(|scope| bundle.manifest.permissions.contains_key(scope)),
        "unknown approved permission"
    );
    ensure!(
        bundle
            .manifest
            .wire_versions
            .iter()
            .any(|version| version == "1.0"),
        "no supported wire version"
    );
    Plugin::compile(&bundle, &destination, alias)?;
    if !destination.try_exists()? {
        let stage = paths.bundles().join(format!(".{}", Uuid::new_v4()));
        config::private_dir(&stage)?;
        let result = (|| {
            let executable = stage.join(&bundle.manifest.executable);
            let contract = stage.join(&bundle.manifest.contract.path);
            fs::create_dir_all(executable.parent().context("missing executable parent")?)?;
            fs::create_dir_all(contract.parent().context("missing contract parent")?)?;
            config::atomic(&stage.join("plugin.json"), &bundle.manifest_bytes, 0o600)?;
            config::atomic(&contract, &bundle.contract_bytes, 0o600)?;
            config::atomic(&executable, &bundle.executable_bytes, 0o700)?;
            fs::rename(&stage, &destination)?;
            fs::File::open(paths.bundles())?.sync_all()?;
            Ok::<_, anyhow::Error>(())
        })();
        if result.is_err() {
            let _ = fs::remove_dir_all(&stage);
        }
        result?;
    }
    Plugin::load(paths, &approval)?;
    approval.store(paths)?;
    Ok(approval.id)
}

const DIALECT: &str = "https://json-schema.org/draft/2020-12/schema";

fn object(value: &Value) -> Result<&Map<String, Value>> {
    value.as_object().context("expected object")
}

fn string(value: Option<&Value>) -> Result<&str> {
    value.and_then(Value::as_str).context("expected string")
}

fn forbidden(fields: &Map<String, Value>, names: &[&str]) -> Result<()> {
    ensure!(
        names.iter().all(|name| !fields.contains_key(*name)),
        "unsupported contract field"
    );
    Ok(())
}

fn permission(value: Option<&Value>, manifest: &Manifest) -> Result<String> {
    let scope = string(value)?;
    ensure!(
        manifest.permissions.contains_key(scope),
        "unknown permission"
    );
    Ok(scope.to_owned())
}

fn schema(value: &Value, document: &Value) -> Result<Schema> {
    object(value)?;
    let mut budget = 2048;
    let expanded = expand(value, document, 0, &mut budget)?;
    ensure!(
        jsonschema::draft202012::meta::is_valid(&expanded),
        "invalid JSON schema"
    );
    Ok(jsonschema::draft202012::options()
        .should_validate_formats(false)
        .with_pattern_options(
            jsonschema::PatternOptions::regex()
                .size_limit(65_536)
                .dfa_size_limit(65_536),
        )
        .build(&expanded)
        .map_err(|_| anyhow::anyhow!("invalid JSON schema"))?)
}

fn expand(value: &Value, document: &Value, depth: usize, budget: &mut usize) -> Result<Value> {
    ensure!(depth <= 24 && *budget > 0, "schema complexity limit");
    *budget -= 1;
    if value.is_boolean() {
        return Ok(value.clone());
    }
    let mut fields = object(value)?.clone();
    forbidden(
        &fields,
        &[
            "$id",
            "id",
            "$anchor",
            "$dynamicRef",
            "$dynamicAnchor",
            "$recursiveRef",
            "$recursiveAnchor",
            "$schema",
            "$vocabulary",
            "patternProperties",
            "contentSchema",
        ],
    )?;
    if let Some(pattern) = fields.get("pattern") {
        let pattern = pattern.as_str().context("invalid pattern")?;
        ensure!(pattern.len() <= 256, "unsupported schema pattern");
    }
    // Local references are expanded before validator construction. Cycles hit the depth bound.
    let reference = fields.remove("$ref");
    for name in ["properties", "dependentSchemas", "$defs"] {
        if let Some(children) = fields.get_mut(name) {
            for child in children
                .as_object_mut()
                .context("invalid schema map")?
                .values_mut()
            {
                *child = expand(child, document, depth + 1, budget)?;
            }
        }
    }
    for name in ["allOf", "anyOf", "oneOf", "prefixItems"] {
        if let Some(children) = fields.get_mut(name) {
            for child in children.as_array_mut().context("invalid schema array")? {
                *child = expand(child, document, depth + 1, budget)?;
            }
        }
    }
    for name in [
        "items",
        "contains",
        "additionalProperties",
        "unevaluatedProperties",
        "unevaluatedItems",
        "propertyNames",
        "not",
        "if",
        "then",
        "else",
    ] {
        if let Some(child) = fields.get_mut(name) {
            *child = expand(child, document, depth + 1, budget)?;
        }
    }
    if let Some(reference) = reference {
        let pointer = reference
            .as_str()
            .and_then(|value| value.strip_prefix("#/"))
            .context("only local JSON Pointer references are supported")?;
        let target = document
            .pointer(&format!("/{pointer}"))
            .context("unresolved schema reference")?;
        let expanded = expand(target, document, depth + 1, budget)?;
        let all_of = fields
            .entry("allOf")
            .or_insert_with(|| Value::Array(Vec::new()));
        all_of
            .as_array_mut()
            .context("invalid allOf")?
            .push(expanded);
    }
    Ok(Value::Object(fields))
}

#[derive(Clone, Debug)]
enum Segment {
    Literal(String),
    Parameter(String),
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 80
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

fn template(path: &str) -> Result<Vec<Segment>> {
    let mut seen = BTreeSet::new();
    let result: Vec<_> = path
        .strip_prefix('/')
        .context("path must start with slash")?
        .split('/')
        .map(|part| {
            if let Some(name) = part
                .strip_prefix('{')
                .and_then(|part| part.strip_suffix('}'))
            {
                ensure!(
                    identifier(name) && seen.insert(name),
                    "invalid or repeated template parameter"
                );
                Ok(Segment::Parameter(name.to_owned()))
            } else {
                ensure!(
                    !part.is_empty()
                        && part.bytes().all(|b| b.is_ascii_lowercase()
                            || b.is_ascii_digit()
                            || matches!(b, b'-' | b'_')),
                    "invalid literal segment"
                );
                Ok(Segment::Literal(part.to_owned()))
            }
        })
        .collect::<Result<_>>()?;
    ensure!(result.len() <= 32 && path.len() <= 1024, "route too long");
    Ok(result)
}

pub struct Topic {
    pub scope: String,
    pub schema: Schema,
}

struct Parameter {
    required: bool,
    schema: Schema,
}

pub type Fields = BTreeMap<String, String>;

pub struct Route {
    pub id: String,
    pub method: String,
    pub scope: String,
    segments: Vec<Segment>,
    path: BTreeMap<String, Parameter>,
    query: BTreeMap<String, Parameter>,
    pub body: Option<(bool, Schema)>,
    pub responses: BTreeMap<u16, Option<Schema>>,
}

impl Route {
    fn compile(
        method: &str,
        segments: &[Segment],
        operation: &Value,
        document: &Value,
        manifest: &Manifest,
    ) -> Result<Self> {
        let operation = object(operation)?;
        forbidden(operation, &["security", "servers", "callbacks", "$ref"])?;
        let id = string(operation.get("operationId"))?;
        ensure!(identifier(id), "invalid operation ID");
        let scope = permission(operation.get("x-local-api-scope"), manifest)?;
        let mut path = BTreeMap::new();
        let mut query = BTreeMap::new();
        if let Some(parameters) = operation.get("parameters") {
            let parameters = parameters.as_array().context("expected parameters array")?;
            ensure!(parameters.len() <= 64, "too many parameters");
            for value in parameters {
                let parameter = object(value)?;
                forbidden(
                    parameter,
                    &["content", "style", "explode", "allowReserved", "$ref"],
                )?;
                let name = string(parameter.get("name"))?;
                ensure!(identifier(name), "invalid parameter name");
                let required = optional_bool(parameter.get("required"))?;
                let definition = parameter
                    .get("schema")
                    .context("missing parameter schema")?;
                ensure!(
                    definition.get("type").and_then(Value::as_str) == Some("string")
                        && definition.get("default").is_none(),
                    "expected string parameter without default"
                );
                let target = match string(parameter.get("in"))? {
                    "path" => {
                        ensure!(required, "path parameter must be required");
                        &mut path
                    }
                    "query" => &mut query,
                    _ => anyhow::bail!("unsupported parameter location"),
                };
                ensure!(
                    target
                        .insert(
                            name.to_owned(),
                            Parameter {
                                required,
                                schema: schema(definition, document)?
                            }
                        )
                        .is_none(),
                    "duplicate parameter name"
                );
            }
        }
        let names: BTreeSet<_> = segments
            .iter()
            .filter_map(|segment| match segment {
                Segment::Parameter(name) => Some(name),
                Segment::Literal(_) => None,
            })
            .collect();
        ensure!(
            path.keys().collect::<BTreeSet<_>>() == names,
            "path parameters do not match template"
        );

        let body = if let Some(body) = operation.get("requestBody") {
            ensure!(method != "get", "GET bodies are unsupported");
            let body = object(body)?;
            forbidden(body, &["$ref"])?;
            Some((
                optional_bool(body.get("required"))?,
                content(
                    body.get("content").context("missing request content")?,
                    document,
                )?,
            ))
        } else {
            None
        };
        let mut responses = BTreeMap::new();
        for (status, response) in object(operation.get("responses").context("missing responses")?)?
        {
            let code: u16 = status.parse()?;
            ensure!(
                status == &code.to_string()
                    && ((200..300).contains(&code) || (400..600).contains(&code)),
                "unsupported response status"
            );
            let response = object(response)?;
            forbidden(response, &["$ref", "headers", "links"])?;
            string(response.get("description"))?;
            let body = response
                .get("content")
                .map(|value| content(value, document))
                .transpose()?;
            ensure!(
                !matches!(code, 204 | 205) || body.is_none(),
                "empty response status declares content"
            );
            responses.insert(code, body);
        }
        ensure!(!responses.is_empty(), "missing response declarations");
        Ok(Self {
            id: id.to_owned(),
            method: method.to_ascii_uppercase(),
            scope,
            segments: segments.to_vec(),
            path,
            query,
            body,
            responses,
        })
    }

    fn overlaps(&self, other: &Self) -> bool {
        self.method == other.method
            && self.segments.len() == other.segments.len()
            && self
                .segments
                .iter()
                .zip(&other.segments)
                .all(|(a, b)| match (a, b) {
                    (Segment::Literal(a), Segment::Literal(b)) => a == b,
                    _ => true,
                })
    }

    pub fn capture(&self, path: &[String]) -> Option<Fields> {
        if path.len() != self.segments.len() {
            return None;
        }
        let mut fields = Fields::new();
        for (segment, value) in self.segments.iter().zip(path) {
            match segment {
                Segment::Literal(expected) if expected != value => return None,
                Segment::Parameter(name) => {
                    fields.insert(name.clone(), value.clone());
                }
                Segment::Literal(_) => {}
            }
        }
        Some(fields)
    }

    pub fn valid_parameters(&self, path: &Fields, query: &Fields) -> bool {
        fn valid(parameters: &BTreeMap<String, Parameter>, values: &Fields) -> bool {
            values.keys().all(|name| parameters.contains_key(name))
                && parameters.iter().all(|(name, spec)| {
                    values.get(name).map_or(!spec.required, |value| {
                        spec.schema.is_valid(&Value::from(value.as_str()))
                    })
                })
        }
        valid(&self.path, path) && valid(&self.query, query)
    }

    pub fn valid_response(&self, status: u16, body: Option<&Value>) -> bool {
        match (self.responses.get(&status), body) {
            (Some(None), None) => true,
            (Some(Some(schema)), Some(value)) => schema.is_valid(value),
            _ => false,
        }
    }
}

fn optional_bool(value: Option<&Value>) -> Result<bool> {
    value.map_or(Ok(false), |value| {
        value.as_bool().context("expected boolean")
    })
}

fn content(value: &Value, document: &Value) -> Result<Schema> {
    let media = object(value)?;
    ensure!(media.len() == 1, "expected only JSON content");
    let json = object(
        media
            .get("application/json")
            .context("expected JSON content")?,
    )?;
    forbidden(json, &["encoding"])?;
    schema(json.get("schema").context("missing JSON schema")?, document)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_overlapping_routes_and_external_references() {
        let manifest = Manifest {
            plugin_id: "test".into(),
            release: "1.0.0".into(),
            wire_versions: vec!["1.0".into()],
            executable: "worker".into(),
            contract: ContractFile {
                path: "openapi.json".into(),
                sha256: String::new(),
            },
            permissions: BTreeMap::from([("read".into(), "Read".into())]),
        };
        let left = json!({"operationId":"left","x-local-api-scope":"read","responses":{"204":{"description":"empty"}}});
        let right = json!({"operationId":"right","x-local-api-scope":"read",
            "parameters":[{"name":"x","in":"path","required":true,"schema":{"type":"string"}}],
            "responses":{"204":{"description":"empty"}}});
        let a = Route::compile(
            "get",
            &template("/a/fixed").unwrap(),
            &left,
            &Value::Null,
            &manifest,
        )
        .unwrap();
        let b = Route::compile(
            "get",
            &template("/a/{x}").unwrap(),
            &right,
            &Value::Null,
            &manifest,
        )
        .unwrap();
        assert!(a.overlaps(&b));
        assert!(schema(&json!({"$ref":"https://example.org/ref"}), &Value::Null).is_err());
    }
}
