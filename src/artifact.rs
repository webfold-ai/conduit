//! A local-first Artifact Server surface. Ported from syndesi's
//! `src/artifact.rs`, unchanged in behavior — it already had almost no
//! syndesi-specific coupling (just this crate's own `hcom` bus, below).
//!
//! The public contract follows Plannotator Artifact Server's useful core:
//! capabilities, projects, staged uploads, immutable versions, review/raw
//! links, and comment threads. The storage face is `kleis::kvlog` AOF: file bytes
//! are content-addressed (sha256), metadata is versioned JSON. Byte-identical to sangdb.
//!
//! A local instance uses `~/.syndesi/artifacts.lake` (or
//! `SYNDESI_ARTIFACT_ROOT`). A centralized instance is the same `web-serve`
//! process with its own root and `SYNDESI_ARTIFACT_URL`; clients do not need
//! a second artifact implementation.

use chrono::Utc;
use hashtrinity::crypto::{blake3, sha256};
use kleis::kvlog::Kvlog;
use serde::{Deserialize, Serialize};

use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const MAX_FILE_BYTES: u64 = 64 * 1024 * 1024;
const MAX_FILES: usize = 256;
const UPLOAD_TTL: Duration = Duration::from_secs(15 * 60);

/// Best-effort callback run after every artifact commit: `(store_root, label,
/// asserted_ids)`. Intended to create a `refs/memoryfold/checkpoints/<sha256>`
/// git ref so the committed bytes are recoverable with a plain git checkout.
///
/// This used to be a direct call to `memoryfold::git_history::checkpoint`. The
/// only memoryfold revs that carry `git_history` have non-optional sibling
/// path dependencies (`../aim-core`, `../modelfold`, `../guardfold`,
/// `../sangdb`) that cannot resolve from a git dependency, so the direct call
/// was what kept this module (and everything built on it) from compiling. The
/// call was also already drifted: `checkpoint` now takes `(path, inventory_json,
/// asserted)` and this site passed a non-JSON label as `inventory_json`.
/// Injecting it keeps the checkpoint wiring available to a host that can
/// depend on memoryfold, without making conduit depend on it.
pub type CheckpointFn = fn(root: &Path, label: &str, asserted: &[String]) -> Result<(), String>;

static CHECKPOINT_HOOK: OnceLock<CheckpointFn> = OnceLock::new();

/// Install the checkpoint hook. Returns `false` if one is already installed.
pub fn set_checkpoint_hook(hook: CheckpointFn) -> bool {
    CHECKPOINT_HOOK.set(hook).is_ok()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Project {
    id: String,
    name: String,
    archived: bool,
    created_at: String,
    updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ArtifactFile {
    path: String,
    #[serde(rename = "mediaType")]
    media_type: String,
    size: u64,
    sha256: String,
    #[serde(rename = "contentRef")]
    content_ref: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ArtifactVersion {
    id: String,
    #[serde(rename = "createdAt")]
    created_at: String,
    #[serde(rename = "manifestDigest")]
    manifest_digest: String,
    #[serde(rename = "entryPath")]
    entry_path: String,
    #[serde(rename = "routingMode")]
    routing_mode: String,
    files: Vec<ArtifactFile>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Artifact {
    id: String,
    #[serde(rename = "projectId")]
    project_id: String,
    name: String,
    tags: Vec<String>,
    #[serde(rename = "accessSetting")]
    access_setting: String,
    #[serde(rename = "currentVersionId")]
    current_version_id: String,
    #[serde(rename = "createdAt")]
    created_at: String,
    #[serde(rename = "updatedAt")]
    updated_at: String,
    versions: Vec<ArtifactVersion>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CommentReply {
    id: String,
    author: String,
    body: String,
    #[serde(rename = "createdAt")]
    created_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CommentThread {
    id: String,
    #[serde(rename = "artifactId")]
    artifact_id: String,
    #[serde(rename = "versionId")]
    version_id: String,
    project_id: Option<String>,
    path: Option<String>,
    anchor: Option<Value>,
    body: String,
    author: String,
    resolved: bool,
    #[serde(rename = "createdAt")]
    created_at: String,
    replies: Vec<CommentReply>,
}

#[derive(Clone, Debug)]
struct UploadFile {
    path: String,
    media_type: String,
    size: u64,
    sha256: String,
    staging_path: PathBuf,
    received: bool,
}

#[derive(Clone, Debug)]
struct Upload {
    // Pre-existing from the original syndesi port: set, never read (lookups
    // go through the HashMap key, not this field). Kept rather than dropped —
    // a faithful port, not a redesign.
    #[allow(dead_code)]
    id: String,
    project_id: String,
    entry_path: String,
    routing_mode: String,
    manifest_digest: String,
    expires_at: SystemTime,
    files: Vec<UploadFile>,
}

struct ArtifactStore {
    root: PathBuf,
    /// Metadata: "ref:<name>" -> JSON { sha256, versions: [{version, timestamp, note, sha256}] }
    meta: Kvlog,
    /// Content blobs: "blob:<sha256>" -> base64(content)
    blobs: Kvlog,
    uploads: HashMap<String, Upload>,
}

static STORES: OnceLock<Mutex<HashMap<PathBuf, Arc<Mutex<ArtifactStore>>>>> = OnceLock::new();

fn root() -> PathBuf {
    if let Ok(path) = std::env::var("SYNDESI_ARTIFACT_ROOT") {
        if !path.trim().is_empty() {
            return PathBuf::from(path);
        }
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| "/var/lib/syndesi".into());
    Path::new(&home).join(".syndesi/artifacts.lake")
}

fn store() -> Arc<Mutex<ArtifactStore>> {
    let root = root();
    let stores = STORES.get_or_init(|| Mutex::new(HashMap::new()));
    let mut stores = stores.lock().unwrap_or_else(|poison| poison.into_inner());
    if let Some(store) = stores.get(&root) {
        return store.clone();
    }
    Kvlog::open(&root, "blobs").expect("open blobs kvlog");
    Kvlog::open(&root, "meta").expect("open meta kvlog");
    let meta = Kvlog::open(&root, "meta").expect("open meta kvlog");
    let blobs = Kvlog::open(&root, "blobs").expect("open blobs kvlog");
    let value = Arc::new(Mutex::new(ArtifactStore {
        root: root.clone(),
        meta,
        blobs,
        uploads: HashMap::new(),
    }));
    stores.insert(root, value.clone());
    value
}

fn with_store<T>(f: impl FnOnce(&mut ArtifactStore) -> Result<T, String>) -> Result<T, String> {
    let store = store();
    let mut store = store
        .lock()
        .map_err(|_| "artifact store lock poisoned".to_string())?;
    f(&mut store)
}

/// No-op: kleis .kvlog is already persistent (every set() appends to the AOF).
fn persist(_store: &ArtifactStore) -> Result<(), String> {
    Ok(())
}

fn now() -> String {
    Utc::now().to_rfc3339()
}

fn millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

fn hex(bytes: &[u8]) -> String {
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        result.push_str(&format!("{byte:02x}"));
    }
    result
}

fn id(prefix: &str, value: impl AsRef<[u8]>) -> String {
    let digest = blake3(value.as_ref());
    format!("{prefix}_{}", &hex(&digest)[..24])
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex(&sha256(bytes))
}

/// List all kvlog keys that start with the given prefix (read-only scan of the
/// in-memory map; equivalent to `Lorelake::list_refs` filtered to a prefix).
fn list_refs_with_prefix(meta: &Kvlog, prefix: &str) -> Vec<String> {
    let all_keys: Vec<String> = meta.keys().cloned().collect();
    let result: Vec<String> = all_keys
        .into_iter()
        .filter(|k| k.starts_with(prefix))
        .collect();
    result
}

/// Delete a kvlog key (equivalent to `Lorelake::delete_ref`).
fn delete_ref(meta: &mut Kvlog, reference: &str) -> Result<(), String> {
    let key = if reference.starts_with("ref:") {
        reference.to_string()
    } else {
        format!("ref:{}", reference)
    };
    meta.del(&key).map_err(|e| format!("del {reference}: {e}"))
}

fn base_url() -> String {
    std::env::var("SYNDESI_ARTIFACT_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:4999".into())
        .trim_end_matches('/')
        .to_string()
}

fn principal() -> String {
    std::env::var("SYNDESI_PRINCIPAL").unwrap_or_else(|_| "local".into())
}

fn json_ref(meta: &Kvlog, blobs: &Kvlog, reference: &str) -> Option<Value> {
    let key = if reference.starts_with("ref:") {
        reference.to_string()
    } else {
        format!("ref:{}", reference)
    };
    let json = meta.get(&key)?;
    let parsed: Value = serde_json::from_str(json).ok()?;
    let parsed: Value = serde_json::from_str(json).ok()?;
    let sha256 = parsed.get("sha256")?.as_str()?;
    let blob_key = format!("blob:{}", sha256);
    let b64 = blobs.get(&blob_key);
    let b64 = b64?;
    let bytes = base64_decode(&b64)?;
    serde_json::from_slice(&bytes).ok()
}

fn put_json(
    meta: &mut Kvlog,
    blobs: &mut Kvlog,
    reference: &str,
    value: &impl Serialize,
) -> Result<(), String> {
    let bytes =
        serde_json::to_vec(value).map_err(|error| format!("serialize {reference}: {error}"))?;
    let sha256 = sha256_hex(&bytes);
    blobs
        .set(&format!("blob:{}", sha256), &base64_encode(&bytes))
        .map_err(|e| format!("blob write: {e}"))?;
    let now = now();
    let entry = json!({
        "sha256": sha256,
        "versions": [{
            "version": 1,
            "timestamp": now,
            "note": "syndesi artifact metadata",
            "sha256": sha256,
        }]
    });
    meta.set(&format!("ref:{}", reference), &entry.to_string())
        .map_err(|e| format!("meta write: {e}"))?;
    Ok(())
}

fn base64_encode(bytes: &[u8]) -> String {
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0];
        let b1 = if chunk.len() > 1 { chunk[1] } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] } else { 0 };
        out.push(alphabet[(b0 >> 2) as usize] as char);
        out.push(alphabet[((b0 & 0x03) << 4 | b1 >> 4) as usize] as char);
        out.push(if chunk.len() > 1 {
            alphabet[((b1 & 0x0F) << 2 | b2 >> 6) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            alphabet[(b2 & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn base64_decode(s: &str) -> Option<Vec<u8>> {
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut lookup = [255u8; 256];
    for (i, &b) in alphabet.iter().enumerate() {
        lookup[b as usize] = i as u8;
    }
    let s = s.trim_end_matches('=');
    let mut out = Vec::new();
    let bytes = s.as_bytes();
    for chunk in bytes.chunks(4) {
        if chunk.is_empty() {
            break;
        }
        let mut vals = [0u8; 4];
        let mut valid = chunk.len();
        for i in 0..chunk.len() {
            vals[i] = lookup[chunk[i] as usize];
            if vals[i] == 255 {
                valid -= 1;
            }
        }
        if valid == 0 {
            continue;
        }
        let b0 = (vals[0] << 2) | (vals[1] >> 4);
        out.push(b0);
        // chunk.len()==2 -> 1 byte (was producing 2 before, the bug)
        // chunk.len()==3 -> 2 bytes
        // chunk.len()==4 -> 3 bytes
        if chunk.len() >= 3 {
            let b1 = ((vals[1] & 0x0F) << 4) | (vals[2] >> 2);
            out.push(b1);
        }
        if chunk.len() == 4 {
            let b2 = ((vals[2] & 0x03) << 6) | vals[3];
            out.push(b2);
        }
    }
    Some(out)
}

fn project_ref(id: &str) -> String {
    format!("artifact/project/{id}")
}

fn artifact_ref(id: &str) -> String {
    format!("artifact/meta/{id}")
}

fn comment_ref(id: &str) -> String {
    format!("artifact/comment/{id}")
}

// Pre-existing from the original syndesi port: never called (uploads are
// looked up by the plain HashMap key, not this ref format). Kept rather than
// dropped — a faithful port, not a redesign.
#[allow(dead_code)]
fn upload_id(upload: &str) -> String {
    format!("artifact_upload/{upload}")
}

fn project_from_value(value: Value) -> Result<Project, String> {
    serde_json::from_value(value).map_err(|error| format!("invalid project metadata: {error}"))
}

fn artifact_from_value(value: Value) -> Result<Artifact, String> {
    serde_json::from_value(value).map_err(|error| format!("invalid artifact metadata: {error}"))
}

fn comment_from_value(value: Value) -> Result<CommentThread, String> {
    serde_json::from_value(value).map_err(|error| format!("invalid comment metadata: {error}"))
}

fn ensure_default_project(store: &mut ArtifactStore) -> Result<Project, String> {
    if let Some(value) = json_ref(&store.meta, &store.blobs, &project_ref("project_default")) {
        return project_from_value(value);
    }
    let timestamp = now();
    let project = Project {
        id: "project_default".into(),
        name: "Syndesi Artifacts".into(),
        archived: false,
        created_at: timestamp.clone(),
        updated_at: timestamp,
    };
    put_json(
        &mut store.meta,
        &mut store.blobs,
        &project_ref(&project.id),
        &project,
    )?;
    persist(store)?;
    Ok(project)
}

fn project_id(value: Option<&Value>, store: &mut ArtifactStore) -> Result<String, String> {
    if let Some(value) = value.and_then(Value::as_str) {
        if value.trim().is_empty() {
            return Err("projectId cannot be blank".into());
        }
        if json_ref(&store.meta, &store.blobs, &project_ref(value)).is_none() {
            return Err(format!("unknown project: {value}"));
        }
        return Ok(value.to_string());
    }
    Ok(ensure_default_project(store)?.id)
}

fn public_file(file: &ArtifactFile) -> Value {
    json!({
        "path": file.path,
        "mediaType": file.media_type,
        "size": file.size,
        "sha256": file.sha256,
    })
}

fn version_json(artifact: &Artifact, version: &ArtifactVersion) -> Value {
    json!({
        "id": version.id,
        "artifactId": artifact.id,
        "projectId": artifact.project_id,
        "createdAt": version.created_at,
        "manifestDigest": version.manifest_digest,
        "entryPath": version.entry_path,
        "routingMode": version.routing_mode,
        "files": version.files.iter().map(public_file).collect::<Vec<_>>(),
        "links": links(&artifact.id, &version.id),
    })
}

fn artifact_json(artifact: &Artifact) -> Value {
    let current = artifact
        .versions
        .iter()
        .find(|version| version.id == artifact.current_version_id);
    json!({
        "id": artifact.id,
        "projectId": artifact.project_id,
        "name": artifact.name,
        "tags": artifact.tags,
        "accessSetting": artifact.access_setting,
        "createdAt": artifact.created_at,
        "updatedAt": artifact.updated_at,
        "currentVersionId": artifact.current_version_id,
        "current": current.map(|version| version_json(artifact, version)),
        "links": current.map(|version| links(&artifact.id, &version.id)),
    })
}

fn links(artifact_id: &str, version_id: &str) -> Value {
    let base = base_url();
    json!({
        "review": format!("{base}/review/{artifact_id}?version={version_id}&view=focus"),
        "artifact": format!("{base}/artifacts/{artifact_id}"),
        "version": format!("{base}/artifact-content/{artifact_id}/{version_id}"),
        "browserUrl": format!("{base}/artifact-content/{artifact_id}/{version_id}"),
    })
}

pub fn capabilities_json() -> String {
    json!({
        "deployment": {"mode": std::env::var("SYNDESI_ARTIFACT_MODE").unwrap_or_else(|_| "local".into())},
        "publishing": {
            "acceptsInlineContent": false,
            "localPathTool": false,
            "maximumDeclaredFiles": MAX_FILES,
            "maximumUploadPlanRequestBytes": 1024 * 1024,
            "workflow": ["artifact_create_upload", "PUT uploadUrl", "artifact_commit_upload"]
        },
        "comparison": {"maximumTextFileBytes": MAX_FILE_BYTES},
        "comments": {"anchorRule": "opaque; point.x and point.y are 0..1", "maximumAnchorBytes": 65536, "maximumBodyCharacters": 20000},
        "projects": {"scope": "project", "omittedProjectRule": "the default Syndesi artifact project is used"},
        "sharing": {"modes": ["account_required", "public_link"]},
        "linkedArtifacts": {"available": false},
        "gitHistory": {"provider": Value::Null, "providerState": "disabled", "limits": {"fileCopyBytes": 0, "logicalCopiedBytes": 0, "logicalReservedBytes": 0, "storageBudgetBytes": Value::Null, "versionCopyBytes": 0}},
    })
    .to_string()
}

pub fn project_list_json() -> String {
    let result = with_store(|store| {
        ensure_default_project(store)?;
        let mut projects = Vec::new();
        for reference in list_refs_with_prefix(&store.meta, "") {
            if let Some(rest) = reference.strip_prefix("ref:") {
                if let Some(id) = rest.strip_prefix("artifact/project/") {
                    if let Some(value) = json_ref(&store.meta, &store.blobs, &project_ref(id)) {
                        projects.push(project_from_value(value)?);
                    }
                }
            }
        }
        projects.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(json!({"projects": projects}).to_string())
    });
    result.unwrap_or_else(|error| json!({"ok": false, "error": error}).to_string())
}

pub fn project_create_json(args: &str) -> Result<String, String> {
    let value: Value =
        serde_json::from_str(args).map_err(|error| format!("project_create: {error}"))?;
    let name = value
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| !name.trim().is_empty())
        .ok_or("project_create needs a non-empty name")?;
    with_store(|store| {
        let project = Project {
            id: id("project", format!("{name}:{}", millis())),
            name: name.trim().to_string(),
            archived: false,
            created_at: now(),
            updated_at: now(),
        };
        put_json(
            &mut store.meta,
            &mut store.blobs,
            &project_ref(&project.id),
            &project,
        )?;
        persist(store)?;
        Ok(json!({"project": project}).to_string())
    })
}

pub fn project_mutation_json(name: &str, args: &str) -> Result<String, String> {
    let value: Value = serde_json::from_str(args).map_err(|error| format!("{name}: {error}"))?;
    let id = value
        .get("projectId")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("{name} needs projectId"))?;
    with_store(|store| {
        let mut project = project_from_value(
            json_ref(&store.meta, &store.blobs, &project_ref(id))
                .ok_or_else(|| format!("unknown project: {id}"))?,
        )?;
        match name {
            "project_rename" => {
                project.name = value
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|name| !name.trim().is_empty())
                    .ok_or("project_rename needs a non-empty name")?
                    .trim()
                    .to_string();
            }
            "project_archive" => project.archived = true,
            "project_unarchive" => project.archived = false,
            _ => return Err(format!("unsupported project operation: {name}")),
        }
        project.updated_at = now();
        put_json(
            &mut store.meta,
            &mut store.blobs,
            &project_ref(id),
            &project,
        )?;
        persist(store)?;
        Ok(json!({"project": project}).to_string())
    })
}

fn declared_files(value: &Value) -> Result<Vec<(String, String, u64, String)>, String> {
    let files = value
        .get("files")
        .and_then(Value::as_array)
        .ok_or("artifact_create_upload needs files[]")?;
    if files.is_empty() || files.len() > MAX_FILES {
        return Err(format!("files must contain 1..{MAX_FILES} entries"));
    }
    let mut result = Vec::with_capacity(files.len());
    for file in files {
        let path = file
            .get("path")
            .and_then(Value::as_str)
            .ok_or("each file needs path")?
            .to_string();
        validate_path(&path)?;
        let size = file
            .get("size")
            .and_then(Value::as_u64)
            .ok_or_else(|| format!("file {path} needs numeric size"))?;
        if size > MAX_FILE_BYTES {
            return Err(format!("file {path} exceeds {MAX_FILE_BYTES} bytes"));
        }
        let sha = file
            .get("sha256")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("file {path} needs sha256"))?
            .to_ascii_lowercase();
        if sha.len() != 64 || !sha.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(format!("file {path} has an invalid SHA-256"));
        }
        let media_type = file
            .get("mediaType")
            .or_else(|| file.get("media_type"))
            .and_then(Value::as_str)
            .unwrap_or("application/octet-stream")
            .to_string();
        result.push((path, media_type, size, sha));
    }
    result.sort_by(|a, b| a.0.cmp(&b.0));
    if result.windows(2).any(|files| files[0].0 == files[1].0) {
        return Err("duplicate artifact file paths are not allowed".into());
    }
    Ok(result)
}

fn validate_path(path: &str) -> Result<(), String> {
    let raw_path = path;
    let path = Path::new(raw_path);
    if raw_path.trim().is_empty()
        || path.is_absolute()
        || path.components().any(|component| {
            matches!(
                component,
                std::path::Component::ParentDir | std::path::Component::RootDir
            )
        })
        || path
            .components()
            .any(|component| component.as_os_str() == ".git")
        || path.to_string_lossy().contains('\\')
    {
        return Err(format!("unsafe artifact path: {raw_path}"));
    }
    Ok(())
}

pub fn create_upload_json(args: &str) -> Result<String, String> {
    let value: Value =
        serde_json::from_str(args).map_err(|error| format!("artifact_create_upload: {error}"))?;
    let files = declared_files(&value)?;
    let entry_path = value
        .get("entryPath")
        .and_then(Value::as_str)
        .ok_or("artifact_create_upload needs entryPath")?
        .to_string();
    validate_path(&entry_path)?;
    if !files.iter().any(|file| file.0 == entry_path) {
        return Err("entryPath must name one declared file".into());
    }
    let routing_mode = value
        .get("routingMode")
        .and_then(Value::as_str)
        .unwrap_or("static")
        .to_string();
    let upload_id = id(
        "upl",
        format!("{}:{}:{}", entry_path, millis(), principal()),
    );
    let project_id = with_store(|store| project_id(value.get("projectId"), store))?;
    let manifest_digest = hex(&sha256(
        serde_json::to_string(&files).unwrap_or_default().as_bytes(),
    ));
    let expires_at = SystemTime::now() + UPLOAD_TTL;
    let response = with_store(|store| {
        let staging = store.root.join("staging");
        std::fs::create_dir_all(&staging)
            .map_err(|error| format!("create staging area: {error}"))?;
        let upload_files = files
            .iter()
            .enumerate()
            .map(|(index, (path, media_type, size, sha))| UploadFile {
                path: path.clone(),
                media_type: media_type.clone(),
                size: *size,
                sha256: sha.clone(),
                staging_path: staging.join(format!("{upload_id}-{index}.part")),
                received: false,
            })
            .collect::<Vec<_>>();
        store.uploads.insert(
            upload_id.clone(),
            Upload {
                id: upload_id.clone(),
                project_id: project_id.clone(),
                entry_path: entry_path.clone(),
                routing_mode: routing_mode.clone(),
                manifest_digest: manifest_digest.clone(),
                expires_at,
                files: upload_files,
            },
        );
        let base = base_url();
        let plans = files
            .iter()
            .enumerate()
            .map(|(index, (path, media_type, size, _sha))| {
                json!({
                    "path": path,
                    "mediaType": media_type,
                    "size": size,
                    "method": "PUT",
                    "uploadUrl": format!("{base}/api/v1/uploads/{upload_id}/files/{index}?projectId={project_id}"),
                    "authorization": {"scheme": "Bearer", "credential": "reuse_the_mcp_bearer_credential"}
                })
            })
            .collect::<Vec<_>>();
        Ok(json!({
            "uploadId": upload_id,
            "projectId": project_id,
            "manifestDigest": manifest_digest,
            "expiresAt": chrono::DateTime::<Utc>::from(expires_at).to_rfc3339(),
            "files": plans,
            "commitUrl": format!("{base}/api/v1/uploads/{upload_id}/commit?projectId={project_id}"),
            "commit": {"mcpTool": "artifact_commit_upload", "uploadId": upload_id},
            "limits": {"maximumFileBytes": MAX_FILE_BYTES}
        })
        .to_string())
    })?;
    Ok(response)
}

pub fn upload_bytes(upload: &str, index: usize, bytes: &[u8]) -> Result<String, String> {
    with_store(|store| {
        let record = store
            .uploads
            .get_mut(upload)
            .ok_or_else(|| format!("unknown or expired upload: {upload}"))?;
        if SystemTime::now() > record.expires_at {
            return Err("upload plan expired".into());
        }
        let file = record
            .files
            .get_mut(index)
            .ok_or_else(|| format!("upload slot {index} does not exist"))?;
        if bytes.len() as u64 != file.size {
            return Err(format!(
                "{} expects {} bytes, received {}",
                file.path,
                file.size,
                bytes.len()
            ));
        }
        if sha256_hex(bytes) != file.sha256 {
            return Err(format!("SHA-256 mismatch for {}", file.path));
        }
        std::fs::write(&file.staging_path, bytes)
            .map_err(|error| format!("stage upload: {error}"))?;
        file.received = true;
        Ok(json!({"ok": true, "uploadId": upload, "path": file.path}).to_string())
    })
}

fn commit_upload_inner(args: &str, upload_override: Option<&str>) -> Result<String, String> {
    let value: Value =
        serde_json::from_str(args).map_err(|error| format!("artifact_commit_upload: {error}"))?;
    let upload_name = upload_override
        .map(str::to_string)
        .or_else(|| {
            value
                .get("uploadId")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .ok_or("artifact_commit_upload needs uploadId")?;
    let idempotency = value
        .get("idempotencyKey")
        .and_then(Value::as_str)
        .unwrap_or(&upload_name)
        .to_string();
    let result = with_store(|store| {
        if let Some(previous) = json_ref(
            &store.meta,
            &store.blobs,
            &format!("artifact/idempotency/{idempotency}"),
        ) {
            return Ok(previous.to_string());
        }
        let upload = store
            .uploads
            .get(&upload_name)
            .cloned()
            .ok_or_else(|| format!("unknown or expired upload: {upload_name}"))?;
        if SystemTime::now() > upload.expires_at {
            return Err("upload plan expired".into());
        }
        if upload.files.iter().any(|file| !file.received) {
            return Err("every planned file must be uploaded before commit".into());
        }
        let target = value.get("target").cloned().unwrap_or_else(|| {
            json!({
                "kind": "new_artifact",
                "name": upload.entry_path
            })
        });
        let target_kind = target
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or("new_artifact");
        let timestamp = now();
        let mut artifact = if target_kind == "new_version" {
            let artifact_id = target
                .get("artifactId")
                .and_then(Value::as_str)
                .ok_or("new_version needs target.artifactId")?;
            artifact_from_value(
                json_ref(&store.meta, &store.blobs, &artifact_ref(artifact_id))
                    .ok_or_else(|| format!("unknown artifact: {artifact_id}"))?,
            )?
        } else {
            let name = target
                .get("name")
                .and_then(Value::as_str)
                .filter(|name| !name.trim().is_empty())
                .unwrap_or(&upload.entry_path);
            Artifact {
                id: id(
                    "art",
                    format!("{}:{}:{}", upload.manifest_digest, name, millis()),
                ),
                project_id: upload.project_id.clone(),
                name: name.to_string(),
                tags: target
                    .get("tags")
                    .and_then(Value::as_array)
                    .map(|tags| {
                        tags.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default(),
                access_setting: target
                    .get("accessSetting")
                    .and_then(Value::as_str)
                    .unwrap_or("account_required")
                    .to_string(),
                current_version_id: String::new(),
                created_at: timestamp.clone(),
                updated_at: timestamp.clone(),
                versions: Vec::new(),
            }
        };
        if target_kind == "new_version"
            && target
                .get("expectedCurrentVersionId")
                .and_then(Value::as_str)
                .is_some_and(|expected| expected != artifact.current_version_id)
        {
            return Err("artifact current version changed; refresh artifact_get and retry".into());
        }
        let version_id = id(
            "ver",
            format!("{}:{}:{}", artifact.id, upload.manifest_digest, millis()),
        );
        let mut files = Vec::new();
        for (index, file) in upload.files.iter().enumerate() {
            let bytes = std::fs::read(&file.staging_path)
                .map_err(|error| format!("read staged {}: {error}", file.path))?;
            let content_ref = format!("artifact/content/{}/{version_id}/{index}", artifact.id);
            store
                .blobs
                .set(&format!("blob:{}", file.sha256), &base64_encode(&bytes))
                .map_err(|e| format!("blob write: {e}"))?;
            files.push(ArtifactFile {
                path: file.path.clone(),
                media_type: file.media_type.clone(),
                size: file.size,
                sha256: file.sha256.clone(),
                content_ref,
            });
        }
        let version = ArtifactVersion {
            id: version_id.clone(),
            created_at: timestamp.clone(),
            manifest_digest: upload.manifest_digest.clone(),
            entry_path: upload.entry_path.clone(),
            routing_mode: upload.routing_mode.clone(),
            files,
        };
        artifact.current_version_id = version_id.clone();
        artifact.updated_at = timestamp;
        artifact.versions.push(version.clone());
        put_json(
            &mut store.meta,
            &mut store.blobs,
            &artifact_ref(&artifact.id),
            &artifact,
        )?;
        // Optional git checkpoint (see `set_checkpoint_hook`). Fails gracefully:
        // a failing hook (e.g. not in a git repo) just logs to stderr, never
        // breaks the commit.
        if let Some(hook) = CHECKPOINT_HOOK.get() {
            if let Err(e) = hook(
                &store.root,
                &format!("artifact/{}", artifact.id),
                &[artifact.id.clone()],
            ) {
                eprintln!("artifact: checkpoint hook failed (non-fatal): {e}");
            }
        }
        // Caretaker-evidence ED25519-signed audit event for every artifact publish.
        // Records who/what/where, never the body (sha256 is the content-addressed handle).
        // Fire-and-forget — never blocks the commit on signer failure.
        let evidence_event = caretaker_evidence::EvidenceEvent::ArtifactPublished(
            caretaker_evidence::ArtifactPublishedEvent {
                ts: chrono::Utc::now(),
                artifact_id: artifact.id.clone(),
                project_id: artifact.project_id.clone(),
                name: artifact.name.clone(),
                tags: artifact.tags.clone(),
                sha256: version.manifest_digest.clone(),
                bytes: version.files.iter().map(|f| f.size).sum(),
                author: principal(),
                session_id: value
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .map(String::from),
            },
        );
        eprintln!("artifact: emitting evidence for {}", artifact.id);
        caretaker_evidence::emit(&evidence_event);
        eprintln!("artifact: evidence emitted");
        let result = json!({
            "artifact": artifact_json(&artifact),
            "version": version_json(&artifact, &version),
            "artifactId": artifact.id,
            "versionId": version.id,
            "projectId": artifact.project_id,
            "manifestDigest": version.manifest_digest,
            "links": links(&artifact.id, &version.id),
            "replayed": false,
        });
        put_json(
            &mut store.meta,
            &mut store.blobs,
            &format!("artifact/idempotency/{idempotency}"),
            &result,
        )?;
        persist(store)?;
        for file in &upload.files {
            let _ = std::fs::remove_file(&file.staging_path);
        }
        store.uploads.remove(&upload_name);
        Ok(result.to_string())
    })?;
    let event = format!("{{\"result\":{result}}}");
    #[allow(deprecated)]
    crate::hcom::append_hcom_event("artifacts", &principal(), "artifact.published", &event);
    Ok(result)
}

pub fn commit_upload_json(args: &str) -> Result<String, String> {
    commit_upload_inner(args, None)
}

pub fn commit_upload_http(upload: &str, args: &str) -> Result<String, String> {
    commit_upload_inner(args, Some(upload))
}

fn find_artifact(store: &ArtifactStore, artifact_id: &str) -> Result<Artifact, String> {
    let v = json_ref(&store.meta, &store.blobs, &artifact_ref(artifact_id));
    artifact_from_value(v.ok_or_else(|| format!("unknown artifact: {artifact_id}"))?)
}

pub fn artifact_list_json(args: &str) -> Result<String, String> {
    let value: Value = serde_json::from_str(args).unwrap_or_else(|_| json!({}));
    with_store(|store| {
        let project = value.get("projectId").and_then(Value::as_str);
        let mut artifacts = Vec::new();
        for reference in list_refs_with_prefix(&store.meta, "") {
            if let Some(rest) = reference.strip_prefix("ref:") {
                if let Some(id) = rest.strip_prefix("artifact/meta/") {
                    if let Ok(artifact) = find_artifact(store, id) {
                        if project.is_none_or(|wanted| wanted == artifact.project_id) {
                            artifacts.push(artifact_json(&artifact));
                        }
                    }
                }
            }
        }
        Ok(json!({"artifacts": artifacts}).to_string())
    })
}

pub fn artifact_get_json(args: &str) -> Result<String, String> {
    let value: Value =
        serde_json::from_str(args).map_err(|error| format!("artifact_get: {error}"))?;
    let artifact_id = value
        .get("artifactId")
        .and_then(Value::as_str)
        .ok_or("artifact_get needs artifactId")?;
    with_store(|store| Ok(artifact_json(&find_artifact(store, artifact_id)?).to_string()))
}

pub fn artifact_open_json(args: &str) -> Result<String, String> {
    let value: Value =
        serde_json::from_str(args).map_err(|error| format!("artifact_open: {error}"))?;
    let artifact_id = value
        .get("artifactId")
        .and_then(Value::as_str)
        .ok_or("artifact_open needs artifactId")?;
    with_store(|store| {
        let artifact = find_artifact(store, artifact_id)?;
        let version_id = value
            .get("versionId")
            .and_then(Value::as_str)
            .unwrap_or(&artifact.current_version_id);
        if !artifact
            .versions
            .iter()
            .any(|version| version.id == version_id)
        {
            return Err(format!("unknown artifact version: {version_id}"));
        }
        Ok(json!({"artifactId": artifact.id, "versionId": version_id, "links": links(&artifact.id, version_id)}).to_string())
    })
}

pub fn artifact_version_list_json(args: &str) -> Result<String, String> {
    let value: Value =
        serde_json::from_str(args).map_err(|error| format!("artifact_version_list: {error}"))?;
    let artifact_id = value
        .get("artifactId")
        .and_then(Value::as_str)
        .ok_or("artifact_version_list needs artifactId")?;
    with_store(|store| {
        let artifact = find_artifact(store, artifact_id)?;
        Ok(json!({"versions": artifact.versions.iter().map(|version| version_json(&artifact, version)).collect::<Vec<_>>()}).to_string())
    })
}

pub fn artifact_diff_json(args: &str) -> Result<String, String> {
    let value: Value =
        serde_json::from_str(args).map_err(|error| format!("artifact_diff: {error}"))?;
    let artifact_id = value
        .get("artifactId")
        .and_then(Value::as_str)
        .ok_or("artifact_diff needs artifactId")?;
    with_store(|store| {
        let artifact = find_artifact(store, artifact_id)?;
        let from = value
            .get("fromVersionId")
            .and_then(Value::as_str)
            .unwrap_or(&artifact.current_version_id);
        let to = value
            .get("toVersionId")
            .and_then(Value::as_str)
            .unwrap_or(&artifact.current_version_id);
        let from_version = artifact
            .versions
            .iter()
            .find(|version| version.id == from)
            .ok_or("unknown fromVersionId")?;
        let to_version = artifact
            .versions
            .iter()
            .find(|version| version.id == to)
            .ok_or("unknown toVersionId")?;
        let mut changes = Vec::new();
        for file in &to_version.files {
            let old = from_version
                .files
                .iter()
                .find(|candidate| candidate.path == file.path);
            changes.push(json!({"path": file.path, "change": match old { None => "added", Some(old) if old.sha256 != file.sha256 => "changed", Some(_) => "unchanged" }}));
        }
        for file in &from_version.files {
            if !to_version
                .files
                .iter()
                .any(|candidate| candidate.path == file.path)
            {
                changes.push(json!({"path": file.path, "change": "removed"}));
            }
        }
        Ok(json!({"artifactId": artifact.id, "fromVersionId": from, "toVersionId": to, "changes": changes}).to_string())
    })
}

pub fn artifact_management_json(name: &str, args: &str) -> Result<String, String> {
    let value: Value = serde_json::from_str(args).map_err(|error| format!("{name}: {error}"))?;
    let artifact_id = value
        .get("artifactId")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("{name} needs artifactId"))?;
    with_store(|store| {
        let mut artifact = find_artifact(store, artifact_id)?;
        match name {
            "artifact_set_visibility" => {
                artifact.access_setting = value
                    .get("accessSetting")
                    .and_then(Value::as_str)
                    .unwrap_or("account_required")
                    .to_string();
            }
            "artifact_set_tags" => {
                artifact.tags = value
                    .get("tags")
                    .and_then(Value::as_array)
                    .map(|tags| {
                        tags.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default();
            }
            "artifact_restore_version" => {
                let version = value
                    .get("versionId")
                    .and_then(Value::as_str)
                    .ok_or("artifact_restore_version needs versionId")?;
                if !artifact
                    .versions
                    .iter()
                    .any(|candidate| candidate.id == version)
                {
                    return Err(format!("unknown artifact version: {version}"));
                }
                artifact.current_version_id = version.to_string();
            }
            "artifact_delete" => {
                delete_ref(&mut store.meta, &artifact_ref(artifact_id))?;
                persist(store)?;
                return Ok(json!({"ok": true, "artifactId": artifact_id}).to_string());
            }
            _ => return Err(format!("unsupported artifact operation: {name}")),
        }
        artifact.updated_at = now();
        put_json(
            &mut store.meta,
            &mut store.blobs,
            &artifact_ref(artifact.id.as_str()),
            &artifact,
        )?;
        persist(store)?;
        Ok(artifact_json(&artifact).to_string())
    })
}

pub fn comment_json(name: &str, args: &str) -> Result<String, String> {
    let value: Value = serde_json::from_str(args).map_err(|error| format!("{name}: {error}"))?;
    with_store(|store| match name {
        "comment_list" => {
            let artifact_id = value
                .get("artifactId")
                .and_then(Value::as_str)
                .ok_or("comment_list needs artifactId")?;
            let version_id = value.get("versionId").and_then(Value::as_str);
            let mut threads = Vec::new();
            for reference in list_refs_with_prefix(&store.meta, "") {
                if let Some(rest) = reference.strip_prefix("ref:") {
                    if let Some(id) = rest.strip_prefix("artifact/comment/") {
                        if let Ok(thread) = comment_from_value(
                            json_ref(&store.meta, &store.blobs, &comment_ref(id))
                                .unwrap_or(Value::Null),
                        ) {
                            if thread.artifact_id == artifact_id
                                && version_id.is_none_or(|wanted| thread.version_id == wanted)
                            {
                                threads.push(thread);
                            }
                        }
                    }
                }
            }
            Ok(json!({"threads": threads}).to_string())
        }
        "comment_get" => {
            let id = value
                .get("threadId")
                .and_then(Value::as_str)
                .ok_or("comment_get needs threadId")?;
            Ok(json_ref(&store.meta, &store.blobs, &comment_ref(id))
                .ok_or_else(|| format!("unknown comment thread: {id}"))?
                .to_string())
        }
        "comment_create" => {
            let artifact_id = value
                .get("artifactId")
                .and_then(Value::as_str)
                .ok_or("comment_create needs artifactId")?;
            let version_id = value
                .get("versionId")
                .and_then(Value::as_str)
                .ok_or("comment_create needs versionId")?;
            let body = value
                .get("body")
                .and_then(Value::as_str)
                .filter(|body| !body.trim().is_empty())
                .ok_or("comment_create needs body")?;
            let thread_id = id(
                "cmt",
                format!("{artifact_id}:{version_id}:{body}:{}", principal()),
            );
            let thread = CommentThread {
                id: thread_id.clone(),
                artifact_id: artifact_id.into(),
                version_id: version_id.into(),
                project_id: value
                    .get("projectId")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                path: value
                    .get("path")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                anchor: value.get("anchor").cloned(),
                body: body.into(),
                author: principal(),
                resolved: false,
                created_at: now(),
                replies: Vec::new(),
            };
            put_json(
                &mut store.meta,
                &mut store.blobs,
                &comment_ref(&thread_id),
                &thread,
            )?;
            persist(store)?;
            Ok(json!({"thread": thread, "replayed": false}).to_string())
        }
        "comment_reply" => {
            let thread_id = value
                .get("threadId")
                .and_then(Value::as_str)
                .ok_or("comment_reply needs threadId")?;
            let body = value
                .get("body")
                .and_then(Value::as_str)
                .filter(|body| !body.trim().is_empty())
                .ok_or("comment_reply needs body")?;
            let mut thread = comment_from_value(
                json_ref(&store.meta, &store.blobs, &comment_ref(thread_id))
                    .ok_or_else(|| format!("unknown comment thread: {thread_id}"))?,
            )?;
            if thread.resolved {
                return Err("resolved comment threads cannot receive replies".into());
            }
            let reply = CommentReply {
                id: id("reply", format!("{thread_id}:{body}:{}", principal())),
                author: principal(),
                body: body.into(),
                created_at: now(),
            };
            thread.replies.push(reply);
            put_json(
                &mut store.meta,
                &mut store.blobs,
                &comment_ref(thread_id),
                &thread,
            )?;
            persist(store)?;
            Ok(json!({"thread": thread, "replayed": false}).to_string())
        }
        "comment_resolve" => {
            let thread_id = value
                .get("threadId")
                .and_then(Value::as_str)
                .ok_or("comment_resolve needs threadId")?;
            let mut thread = comment_from_value(
                json_ref(&store.meta, &store.blobs, &comment_ref(thread_id))
                    .ok_or_else(|| format!("unknown comment thread: {thread_id}"))?,
            )?;
            thread.resolved = value
                .get("resolved")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            put_json(
                &mut store.meta,
                &mut store.blobs,
                &comment_ref(thread_id),
                &thread,
            )?;
            persist(store)?;
            Ok(json!({"thread": thread}).to_string())
        }
        "comment_update" => {
            let thread_id = value
                .get("threadId")
                .and_then(Value::as_str)
                .ok_or("comment_update needs threadId")?;
            let mut thread = comment_from_value(
                json_ref(&store.meta, &store.blobs, &comment_ref(thread_id))
                    .ok_or_else(|| format!("unknown comment thread: {thread_id}"))?,
            )?;
            if thread.author != principal() {
                return Err("only the comment author may edit it".into());
            }
            thread.body = value
                .get("body")
                .and_then(Value::as_str)
                .unwrap_or(&thread.body)
                .to_string();
            if let Some(anchor) = value.get("anchor") {
                thread.anchor = Some(anchor.clone());
            }
            put_json(
                &mut store.meta,
                &mut store.blobs,
                &comment_ref(thread_id),
                &thread,
            )?;
            persist(store)?;
            Ok(json!({"thread": thread}).to_string())
        }
        "comment_delete" => {
            let thread_id = value
                .get("threadId")
                .and_then(Value::as_str)
                .ok_or("comment_delete needs threadId")?;
            delete_ref(&mut store.meta, &comment_ref(thread_id))?;
            persist(store)?;
            Ok(json!({"ok": true, "threadId": thread_id}).to_string())
        }
        _ => Err(format!("unsupported comment operation: {name}")),
    })
}

pub fn content_for(
    artifact_id: &str,
    version_id: Option<&str>,
    path: Option<&str>,
) -> Result<(Vec<u8>, String), String> {
    with_store(|store| {
        let artifact = find_artifact(store, artifact_id)?;
        let version_id = version_id.unwrap_or(&artifact.current_version_id);
        let version = artifact
            .versions
            .iter()
            .find(|version| version.id == version_id)
            .ok_or_else(|| format!("unknown artifact version: {version_id}"))?;
        let path = path.unwrap_or(&version.entry_path);
        let file = version
            .files
            .iter()
            .find(|file| file.path == path)
            .ok_or_else(|| format!("unknown artifact file: {path}"))?;
        // `commit_upload` stores the bytes under `blob:<sha256>`; the
        // `content_ref` carries the version/index locator, not the digest.
        let b64 = store
            .blobs
            .get(&format!("blob:{}", file.sha256))
            .ok_or("artifact content missing")?;
        let bytes = base64_decode(b64).ok_or("artifact content decode failed")?;
        Ok((bytes, file.media_type.clone()))
    })
}

pub fn review_html(artifact_id: &str, version_id: Option<&str>) -> Result<String, String> {
    let artifact = with_store(|store| find_artifact(store, artifact_id))?;
    let version = version_id.unwrap_or(&artifact.current_version_id);
    if !artifact
        .versions
        .iter()
        .any(|candidate| candidate.id == version)
    {
        return Err(format!("unknown artifact version: {version}"));
    }
    let content = format!("/artifact-content/{artifact_id}/{version}");
    Ok(format!(
        r#"<!doctype html><meta charset="utf-8"><title>{}</title><style>html,body,iframe{{width:100%;height:100%;margin:0;border:0;background:#111;color:#eee}}header{{height:42px;padding:0 16px;box-sizing:border-box;display:flex;align-items:center;font:14px system-ui;color:#ddd;background:#171717}}iframe{{height:calc(100% - 42px)}}</style><header>{} · {}</header><iframe sandbox="allow-forms allow-modals allow-popups" src="{}"></iframe>"#,
        html_escape(&artifact.name),
        html_escape(&artifact.name),
        html_escape(version),
        content
    ))
}

fn html_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

pub fn call_json(name: &str, args: &str) -> Result<String, String> {
    match name {
        "artifact_capabilities" => Ok(capabilities_json()),
        "project_list" => Ok(project_list_json()),
        "project_create" => project_create_json(args),
        "project_rename" | "project_archive" | "project_unarchive" => {
            project_mutation_json(name, args)
        }
        "artifact_create_upload" => create_upload_json(args),
        "artifact_commit_upload" => commit_upload_json(args),
        "artifact_list" => artifact_list_json(args),
        "artifact_get" => artifact_get_json(args),
        "artifact_open" => artifact_open_json(args),
        "artifact_version_list" => artifact_version_list_json(args),
        "artifact_diff" => artifact_diff_json(args),
        "artifact_set_visibility"
        | "artifact_set_tags"
        | "artifact_restore_version"
        | "artifact_delete" => artifact_management_json(name, args),
        "comment_list" | "comment_get" | "comment_create" | "comment_reply" | "comment_update"
        | "comment_resolve" | "comment_delete" => comment_json(name, args),
        _ => Err(format!("unknown Syndesi artifact operation: {name}")),
    }
}

pub fn tool_is_read(name: &str) -> bool {
    matches!(
        name,
        "artifact_capabilities"
            | "project_list"
            | "artifact_list"
            | "artifact_get"
            | "artifact_open"
            | "artifact_version_list"
            | "artifact_diff"
            | "comment_list"
            | "comment_get"
    )
}

pub fn is_artifact_tool(name: &str) -> bool {
    matches!(
        name,
        "artifact_capabilities"
            | "project_list"
            | "project_create"
            | "project_rename"
            | "project_archive"
            | "project_unarchive"
            | "artifact_create_upload"
            | "artifact_commit_upload"
            | "artifact_list"
            | "artifact_get"
            | "artifact_open"
            | "artifact_version_list"
            | "artifact_diff"
            | "artifact_set_visibility"
            | "artifact_set_tags"
            | "artifact_restore_version"
            | "artifact_delete"
            | "comment_list"
            | "comment_get"
            | "comment_create"
            | "comment_reply"
            | "comment_update"
            | "comment_resolve"
            | "comment_delete"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    /// Serializes tests that mutate process-global env vars
    /// (`SYNDESI_ARTIFACT_ROOT`/`SYNDESI_ARTIFACT_URL`). Local to this module
    /// rather than shared with `hcom`'s `hcom_test_lock` — different env
    /// vars, no reason to entangle two unrelated test suites on one lock.
    static ENV_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn with_env_lock<R>(f: impl FnOnce() -> R) -> R {
        let _guard = ENV_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        f()
    }

    #[test]
    fn staged_publish_round_trip_is_content_addressed() {
        with_env_lock(|| {
            let root = format!("/var/tmp/syndesi-artifact-test-{}", millis());
            let old_root = std::env::var_os("SYNDESI_ARTIFACT_ROOT");
            let old_url = std::env::var_os("SYNDESI_ARTIFACT_URL");
            std::env::set_var("SYNDESI_ARTIFACT_ROOT", &root);
            std::env::set_var("SYNDESI_ARTIFACT_URL", "http://127.0.0.1:4999");
            let bytes = b"<h1>hello</h1>";
            let args = json!({"entryPath":"index.html","files":[{"path":"index.html","size":bytes.len(),"sha256":sha256_hex(bytes),"mediaType":"text/html"}]}).to_string();
            let plan = create_upload_json(&args).unwrap();
            let upload = serde_json::from_str::<Value>(&plan).unwrap()["uploadId"]
                .as_str()
                .unwrap()
                .to_string();
            upload_bytes(&upload, 0, bytes).unwrap();
            let published = commit_upload_json(&json!({"uploadId":upload,"idempotencyKey":"test-artifact-1","target":{"kind":"new_artifact","name":"hello"}}).to_string()).unwrap();
            let value: Value = serde_json::from_str(&published).unwrap();
            let artifact_id = value["artifactId"].as_str().unwrap();
            let version_id = value["versionId"].as_str().unwrap();
            let (read, media) = content_for(artifact_id, Some(version_id), None).unwrap();
            assert_eq!(read, bytes);
            assert_eq!(media, "text/html");
            assert!(artifact_list_json("{}").unwrap().contains(artifact_id));

            match old_root {
                Some(value) => std::env::set_var("SYNDESI_ARTIFACT_ROOT", value),
                None => std::env::remove_var("SYNDESI_ARTIFACT_ROOT"),
            }
            match old_url {
                Some(value) => std::env::set_var("SYNDESI_ARTIFACT_URL", value),
                None => std::env::remove_var("SYNDESI_ARTIFACT_URL"),
            }
            let _ = fs::remove_dir_all(root);
        });
    }

    static HOOK_CALLS: Mutex<Vec<(String, Vec<String>)>> = Mutex::new(Vec::new());

    fn recording_hook(_root: &Path, label: &str, asserted: &[String]) -> Result<(), String> {
        HOOK_CALLS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((label.to_string(), asserted.to_vec()));
        // A failing hook must never break the commit.
        Err("recording hook always reports failure".to_string())
    }

    #[test]
    fn commit_runs_the_checkpoint_hook_and_survives_its_failure() {
        with_env_lock(|| {
            let root = format!("/var/tmp/syndesi-artifact-hook-test-{}", millis());
            let old_root = std::env::var_os("SYNDESI_ARTIFACT_ROOT");
            let old_url = std::env::var_os("SYNDESI_ARTIFACT_URL");
            std::env::set_var("SYNDESI_ARTIFACT_ROOT", &root);
            std::env::set_var("SYNDESI_ARTIFACT_URL", "http://127.0.0.1:4999");
            // The hook is process-global and set-once; another test in this
            // binary may have installed it already, which is fine — only
            // `recording_hook` writes HOOK_CALLS.
            let _ = set_checkpoint_hook(recording_hook);
            let bytes = b"<h1>hook</h1>";
            let args = json!({"entryPath":"index.html","files":[{"path":"index.html","size":bytes.len(),"sha256":sha256_hex(bytes),"mediaType":"text/html"}]}).to_string();
            let plan = create_upload_json(&args).unwrap();
            let upload = serde_json::from_str::<Value>(&plan).unwrap()["uploadId"]
                .as_str()
                .unwrap()
                .to_string();
            upload_bytes(&upload, 0, bytes).unwrap();
            let published = commit_upload_json(&json!({"uploadId":upload,"idempotencyKey":"test-artifact-hook-1","target":{"kind":"new_artifact","name":"hooked"}}).to_string()).unwrap();
            let value: Value = serde_json::from_str(&published).unwrap();
            let artifact_id = value["artifactId"].as_str().unwrap().to_string();

            let calls = HOOK_CALLS.lock().unwrap_or_else(|e| e.into_inner());
            assert!(
                calls.iter().any(
                    |(label, asserted)| label == &format!("artifact/{artifact_id}")
                        && asserted == &[artifact_id.clone()]
                ),
                "hook not called for {artifact_id}: {calls:?}"
            );
            drop(calls);

            match old_root {
                Some(value) => std::env::set_var("SYNDESI_ARTIFACT_ROOT", value),
                None => std::env::remove_var("SYNDESI_ARTIFACT_ROOT"),
            }
            match old_url {
                Some(value) => std::env::set_var("SYNDESI_ARTIFACT_URL", value),
                None => std::env::remove_var("SYNDESI_ARTIFACT_URL"),
            }
            let _ = fs::remove_dir_all(root);
        });
    }
}
