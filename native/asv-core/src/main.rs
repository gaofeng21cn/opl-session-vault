use flate2::read::MultiGzDecoder;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::env;
use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::io::FromRawFd;
use std::path::{Component, Path, PathBuf};
use std::process;

const CODEX_TOP_FIELDS: &[&str] = &[
    "timestamp",
    "time",
    "created_at",
    "type",
    "model",
    "model_name",
    "usage",
];

const CODEX_SESSION_META_FIELDS: &[&str] = &[
    "id",
    "forked_from_id",
    "source",
    "thread_source",
    "cwd",
    "model_provider",
    "agent_nickname",
];

const CODEX_TURN_CONTEXT_FIELDS: &[&str] = &["type", "model", "model_name", "model_info", "turn_id"];

const CODEX_DEFAULT_PAYLOAD_FIELDS: &[&str] =
    &["type", "model", "model_name", "model_info", "info", "turn_id"];

const CODEX_USAGE_RECORD_FIELDS: &[&str] = &[
    "input_tokens",
    "output_tokens",
    "cached_input_tokens",
    "cache_read_input_tokens",
    "reasoning_output_tokens",
    "total_tokens",
    "service_tier",
];

const CODEX_SYSTEM_INJECTED_PREFIXES: &[&str] = &[
    "<environment_context>",
    "<system-reminder>",
    "<user_instructions>",
];

const ALLOWED_DEPENDENCY_LOCKS: &[&str] = &[
    "uv.lock",
    "yarn.lock",
    "bun.lock",
    "poetry.lock",
    "Pipfile.lock",
    "Cargo.lock",
];

#[derive(Serialize)]
struct ProjectionMetrics {
    source_bytes: u64,
    dest_bytes: u64,
    token_events: u64,
}

#[derive(Deserialize)]
struct BatchItem {
    client: String,
    source: String,
    dest: String,
}

#[derive(Serialize)]
struct BatchResultItem {
    source: String,
    dest: String,
    source_bytes: u64,
    dest_bytes: u64,
    token_events: u64,
}

fn selected_fields(src: &Map<String, Value>, names: &[&str]) -> Map<String, Value> {
    let mut out = Map::new();
    for &name in names {
        if let Some(v) = src.get(name) {
            out.insert(name.to_string(), v.clone());
        }
    }
    out
}

fn project_codex_user_message(val: Option<&Value>) -> String {
    let Some(Value::String(s)) = val else {
        return String::new();
    };
    let stripped = s.trim_start();
    for &prefix in CODEX_SYSTEM_INJECTED_PREFIXES {
        if stripped.starts_with(prefix) {
            return prefix.to_string();
        }
    }
    "user".to_string()
}

pub fn project_codex_record(obj: &Map<String, Value>) -> Map<String, Value> {
    let mut projected = selected_fields(obj, CODEX_TOP_FIELDS);
    let obj_type = obj.get("type").and_then(Value::as_str);

    if let Some(Value::Object(payload)) = obj.get("payload") {
        let payload_fields = match obj_type {
            Some("session_meta") => CODEX_SESSION_META_FIELDS,
            Some("turn_context") => CODEX_TURN_CONTEXT_FIELDS,
            _ => CODEX_DEFAULT_PAYLOAD_FIELDS,
        };
        let mut projected_payload = selected_fields(payload, payload_fields);

        if obj_type == Some("token_usage_record") {
            for &k in &["response_id", "thread_id", "service_tier"] {
                if let Some(v) = payload.get(k) {
                    projected_payload.insert(k.to_string(), v.clone());
                }
            }
            if let Some(Value::Object(usage)) = payload.get("usage") {
                projected_payload.insert(
                    "usage".to_string(),
                    Value::Object(selected_fields(usage, CODEX_USAGE_RECORD_FIELDS)),
                );
            }
        }

        if obj_type == Some("world_state") {
            if let Some(Value::Object(state)) = payload.get("state") {
                if let Some(Value::String(model)) = state.get("model") {
                    let mut st = Map::new();
                    st.insert("model".to_string(), Value::String(model.clone()));
                    projected_payload.insert("state".to_string(), Value::Object(st));
                }
            }
        }

        if obj_type == Some("event_msg") {
            let ptype = payload.get("type").and_then(Value::as_str);
            if ptype == Some("thread_settings_applied") {
                if let Some(Value::Object(ts)) = payload.get("thread_settings") {
                    projected_payload.insert(
                        "thread_settings".to_string(),
                        Value::Object(selected_fields(ts, &["service_tier"])),
                    );
                }
            }
            if ptype == Some("user_message") {
                let msg = project_codex_user_message(payload.get("message"));
                projected_payload.insert("message".to_string(), Value::String(msg));
            }
        }

        projected.insert("payload".to_string(), Value::Object(projected_payload));
    }

    for &container_name in &["data", "result", "response"] {
        if let Some(Value::Object(container)) = obj.get(container_name) {
            if matches!(container.get("usage"), Some(Value::Object(_))) {
                projected.insert(
                    container_name.to_string(),
                    Value::Object(selected_fields(
                        container,
                        &["timestamp", "time", "created_at", "model", "model_name", "usage"],
                    )),
                );
            }
        }
    }

    projected
}

pub fn project_openclaw_record(event: &Map<String, Value>) -> Map<String, Value> {
    let mut result = selected_fields(event, &["type", "id", "parentId", "timestamp"]);
    let kind = event.get("type").and_then(Value::as_str);
    if kind == Some("message") {
        if let Some(Value::Object(message)) = event.get("message") {
            result.insert(
                "message".to_string(),
                Value::Object(selected_fields(
                    message,
                    &[
                        "role",
                        "api",
                        "provider",
                        "model",
                        "usage",
                        "timestamp",
                        "idempotencyKey",
                    ],
                )),
            );
        }
    } else if kind == Some("model_change") {
        for &k in &["modelId", "provider"] {
            if let Some(v) = event.get(k) {
                result.insert(k.to_string(), v.clone());
            }
        }
    } else if kind == Some("custom")
        && event.get("customType").and_then(Value::as_str) == Some("model-snapshot")
    {
        result.insert(
            "customType".to_string(),
            Value::String("model-snapshot".to_string()),
        );
        if let Some(Value::Object(data)) = event.get("data") {
            result.insert(
                "data".to_string(),
                Value::Object(selected_fields(data, &["modelId", "provider"])),
            );
        }
    }
    result
}

fn open_session_reader(path: &Path) -> io::Result<Box<dyn BufRead>> {
    let file = File::open(path)?;
    let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
    if name.ends_with(".gz") {
        Ok(Box::new(BufReader::with_capacity(
            128 * 1024,
            MultiGzDecoder::new(file),
        )))
    } else if name.ends_with(".zst") {
        let dec = zstd::stream::read::Decoder::new(file)?;
        Ok(Box::new(BufReader::with_capacity(128 * 1024, dec)))
    } else {
        Ok(Box::new(BufReader::with_capacity(128 * 1024, file)))
    }
}

fn atomic_temp_path(dest: &Path) -> PathBuf {
    let fname = dest
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("output");
    let pid = process::id();
    let tid = format!("{:?}", std::thread::current().id())
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect::<String>();
    dest.with_file_name(format!(".{fname}.{pid}.{tid}.asvtmp"))
}

fn project_file_impl(source: &Path, dest: &Path, is_openclaw: bool) -> io::Result<ProjectionMetrics> {
    let source_bytes = fs::metadata(source)?.len();
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp_path = atomic_temp_path(dest);
    let result = (|| -> io::Result<ProjectionMetrics> {
        let mut reader = open_session_reader(source)?;
        let out_file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o644)
            .open(&tmp_path)?;
        let mut writer = BufWriter::with_capacity(128 * 1024, out_file);
        let mut raw_buf = Vec::with_capacity(16 * 1024);
        let mut token_events: u64 = 0;

        loop {
            raw_buf.clear();
            let n = reader.read_until(b'\n', &mut raw_buf)?;
            if n == 0 {
                break;
            }
            let line = String::from_utf8_lossy(&raw_buf);
            let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
            if is_openclaw && trimmed.trim().is_empty() {
                continue;
            }
            let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(trimmed) else {
                continue;
            };

            let projected = if is_openclaw {
                project_openclaw_record(&obj)
            } else {
                if obj.get("type").and_then(Value::as_str) == Some("event_msg") {
                    if let Some(Value::Object(payload)) = obj.get("payload") {
                        if payload.get("type").and_then(Value::as_str) == Some("token_count") {
                            token_events += 1;
                        }
                    }
                }
                project_codex_record(&obj)
            };

            serde_json::to_writer(&mut writer, &projected)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            writer.write_all(b"\n")?;
        }

        writer.flush()?;
        let inner = writer.into_inner().map_err(|e| e.into_error())?;
        inner.sync_all()?;
        let dest_bytes = inner.metadata()?.len();
        drop(inner);
        fs::rename(&tmp_path, dest)?;
        Ok(ProjectionMetrics {
            source_bytes,
            dest_bytes,
            token_events,
        })
    })();

    if result.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    result
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct StatSignature {
    fields: [i128; 7],
    latest_sec_ns: (i64, i64),
    mode: u32,
    dev: u64,
    size: u64,
}

fn stat_from_libc(st: &libc::stat) -> StatSignature {
    let dev = st.st_dev as u64;
    let ino = st.st_ino as u64;
    let size = st.st_size as u64;
    let nlink = st.st_nlink as u64;
    let mode = st.st_mode as u32;
    let imode = (mode & 0o7777) as i128;

    #[cfg(target_os = "macos")]
    let (mtime_s, mtime_ns, ctime_s, ctime_ns, btime_s, btime_ns) = (
        st.st_mtime,
        st.st_mtime_nsec,
        st.st_ctime,
        st.st_ctime_nsec,
        st.st_birthtime,
        st.st_birthtime_nsec,
    );

    #[cfg(not(target_os = "macos"))]
    let (mtime_s, mtime_ns, ctime_s, ctime_ns, btime_s, btime_ns) = (
        st.st_mtime,
        st.st_mtime_nsec,
        st.st_ctime,
        st.st_ctime_nsec,
        0i64,
        0i64,
    );

    let mtime_total_ns = (mtime_s as i128) * 1_000_000_000 + (mtime_ns as i128);
    let ctime_total_ns = (ctime_s as i128) * 1_000_000_000 + (ctime_ns as i128);

    let mut latest = (mtime_s, mtime_ns);
    if (ctime_s, ctime_ns) > latest {
        latest = (ctime_s, ctime_ns);
    }
    if (btime_s, btime_ns) > latest {
        latest = (btime_s, btime_ns);
    }

    StatSignature {
        fields: [
            st.st_dev as i128,
            ino as i128,
            st.st_size as i128,
            mtime_total_ns,
            ctime_total_ns,
            nlink as i128,
            imode,
        ],
        latest_sec_ns: latest,
        mode,
        dev,
        size,
    }
}

fn lstat_sig(path: &Path) -> Result<StatSignature, String> {
    let c_path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| format!("invalid path containing NUL: {}", path.display()))?;
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::lstat(c_path.as_ptr(), &mut st) };
    if rc != 0 {
        return Err(format!(
            "lstat failed for {}: {}",
            path.display(),
            io::Error::last_os_error()
        ));
    }
    Ok(stat_from_libc(&st))
}

fn fstat_sig(fd: i32) -> Result<StatSignature, String> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::fstat(fd, &mut st) };
    if rc != 0 {
        return Err(format!("fstat failed: {}", io::Error::last_os_error()));
    }
    Ok(stat_from_libc(&st))
}

fn assert_no_links(path: &Path) -> Result<(), String> {
    let mut cur = PathBuf::new();
    for comp in path.components() {
        cur.push(comp);
        if matches!(comp, Component::RootDir) {
            continue;
        }
        if let Ok(meta) = fs::symlink_metadata(&cur) {
            if meta.file_type().is_symlink() {
                return Err(format!("symlink excluded: {}", cur.display()));
            }
        }
    }
    Ok(())
}

fn hash_file_nofollow(path: &Path, expected_sig: &StatSignature) -> Result<String, String> {
    let c_path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| format!("invalid path: {}", path.display()))?;
    let fd = unsafe { libc::open(c_path.as_ptr(), libc::O_RDONLY | libc::O_NOFOLLOW) };
    if fd < 0 {
        return Err(format!(
            "open O_NOFOLLOW failed for {}: {}",
            path.display(),
            io::Error::last_os_error()
        ));
    }
    let mut file = unsafe { File::from_raw_fd(fd) };
    let before = fstat_sig(fd)?;
    if before.fields != expected_sig.fields {
        return Err(format!("file changed during hashing: {}", path.display()));
    }
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1024 * 1024];
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| format!("read failed for {}: {}", path.display(), e))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let after_fd = fstat_sig(fd)?;
    let after_lstat = lstat_sig(path)?;
    if before.fields != after_fd.fields || before.fields != after_lstat.fields {
        return Err(format!("file changed while reading: {}", path.display()));
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn format_utc_iso_from_sec_ns(sec: i64, nsec: i64) -> String {
    // Match Python datetime.fromtimestamp(float_ts, UTC).isoformat() microsecond precision
    let total_us = (sec as i128) * 1_000_000 + ((nsec as i128 + 500) / 1_000);
    let secs = total_us.div_euclid(1_000_000) as i64;
    let micros = total_us.rem_euclid(1_000_000) as u32;

    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let hour = sod / 3600;
    let min = (sod % 3600) / 60;
    let sec_part = sod % 60;

    // Howard Hinnant civil_from_days algorithm
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };

    if micros == 0 {
        format!("{year:04}-{m:02}-{d:02}T{hour:02}:{min:02}:{sec_part:02}+00:00")
    } else {
        format!("{year:04}-{m:02}-{d:02}T{hour:02}:{min:02}:{sec_part:02}.{micros:06}+00:00")
    }
}

#[derive(Serialize)]
struct ColdDirRow {
    member: String,
    signature: [i128; 7],
}

#[derive(Serialize)]
struct ColdFileRow {
    member: String,
    bytes: u64,
    signature: [i128; 7],
    #[serde(skip_serializing_if = "Option::is_none")]
    sha256: Option<String>,
}

#[derive(Serialize)]
struct ColdCollectOutput {
    files: Vec<ColdFileRow>,
    directories: Vec<ColdDirRow>,
    latest_write_creation_or_ctime: String,
    file_count: usize,
    logical_bytes: u64,
}

fn collect_cold(root: &Path, source: &Path, with_hashes: bool) -> Result<ColdCollectOutput, String> {
    assert_no_links(source)?;
    if source == root || !source.starts_with(root) {
        return Err("cold unit must be strictly inside Codex home".to_string());
    }
    let root_sig = lstat_sig(root)?;
    let allowed_locks: HashSet<&str> = ALLOWED_DEPENDENCY_LOCKS.iter().copied().collect();

    let mut pending_files: Vec<(PathBuf, String, StatSignature)> = Vec::new();
    let mut directories: Vec<ColdDirRow> = Vec::new();
    let mut latest = (0i64, 0i64);
    let mut stack = vec![source.to_path_buf()];

    while let Some(path) = stack.pop() {
        let info = lstat_sig(&path)?;
        if info.dev != root_sig.dev {
            return Err(format!("cross-volume batch excluded: {}", path.display()));
        }
        if info.latest_sec_ns > latest {
            latest = info.latest_sec_ns;
        }
        let rel = path
            .strip_prefix(root)
            .map_err(|_| "cold unit must be strictly inside Codex home".to_string())?;
        let member = rel
            .components()
            .map(|c| c.as_os_str().to_string_lossy())
            .collect::<Vec<_>>()
            .join("/");

        let ftype = info.mode & (libc::S_IFMT as u32);
        if ftype == (libc::S_IFDIR as u32) {
            directories.push(ColdDirRow {
                member,
                signature: info.fields,
            });
            let entries = fs::read_dir(&path)
                .map_err(|e| format!("scandir failed for {}: {}", path.display(), e))?;
            for entry in entries {
                let entry = entry.map_err(|e| format!("scandir entry error: {}", e))?;
                stack.push(entry.path());
            }
        } else if ftype == (libc::S_IFREG as u32) {
            let fname = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
            let suffix = path.extension().and_then(|s| s.to_str()).unwrap_or("");
            if matches!(fname, ".git" | ".lease" | "lease" | "lock")
                || suffix == "lease"
                || (suffix == "lock" && !allowed_locks.contains(fname))
            {
                return Err(format!(
                    "worktree or lock/lease material is retained: {}",
                    path.display()
                ));
            }
            pending_files.push((path, member, info));
        } else {
            return Err(format!(
                "symlink or special file excluded: {}",
                path.display()
            ));
        }
    }

    let mut files: Vec<ColdFileRow> = if with_hashes {
        pending_files
            .into_par_iter()
            .map(|(path, member, info)| {
                let digest = hash_file_nofollow(&path, &info)?;
                Ok(ColdFileRow {
                    member,
                    bytes: info.size,
                    signature: info.fields,
                    sha256: Some(digest),
                })
            })
            .collect::<Result<Vec<_>, String>>()?
    } else {
        pending_files
            .into_iter()
            .map(|(_path, member, info)| ColdFileRow {
                member,
                bytes: info.size,
                signature: info.fields,
                sha256: None,
            })
            .collect()
    };

    files.sort_by(|a, b| a.member.cmp(&b.member));
    directories.sort_by(|a, b| a.member.cmp(&b.member));
    let file_count = files.len();
    let logical_bytes = files.iter().map(|f| f.bytes).sum();

    Ok(ColdCollectOutput {
        files,
        directories,
        latest_write_creation_or_ctime: format_utc_iso_from_sec_ns(latest.0, latest.1),
        file_count,
        logical_bytes,
    })
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!("Usage: asv-core <project-codex|project-openclaw|project-batch|collect-cold> ...");
        process::exit(2);
    }

    match args[1].as_str() {
        "project-codex" | "project-openclaw" => {
            if args.len() != 4 {
                eprintln!("Usage: asv-core {} <source> <dest>", args[1]);
                process::exit(2);
            }
            let is_openclaw = args[1] == "project-openclaw";
            match project_file_impl(Path::new(&args[2]), Path::new(&args[3]), is_openclaw) {
                Ok(metrics) => {
                    println!("{}", serde_json::to_string(&metrics).unwrap());
                }
                Err(e) => {
                    eprintln!("{e}");
                    process::exit(1);
                }
            }
        }
        "project-batch" => {
            let mut input = String::new();
            if let Err(e) = io::stdin().read_to_string(&mut input) {
                eprintln!("stdin read error: {e}");
                process::exit(1);
            }
            let items: Vec<BatchItem> = match serde_json::from_str(&input) {
                Ok(v) => v,
                Err(e) => {
                    eprintln!("invalid batch JSON: {e}");
                    process::exit(2);
                }
            };
            let results: Result<Vec<BatchResultItem>, String> = items
                .into_par_iter()
                .map(|item| {
                    let is_openclaw = item.client == "openclaw";
                    let m = project_file_impl(
                        Path::new(&item.source),
                        Path::new(&item.dest),
                        is_openclaw,
                    )
                    .map_err(|e| format!("{}: {e}", item.source))?;
                    Ok(BatchResultItem {
                        source: item.source,
                        dest: item.dest,
                        source_bytes: m.source_bytes,
                        dest_bytes: m.dest_bytes,
                        token_events: m.token_events,
                    })
                })
                .collect();
            match results {
                Ok(out) => println!("{}", serde_json::to_string(&out).unwrap()),
                Err(e) => {
                    eprintln!("{e}");
                    process::exit(1);
                }
            }
        }
        "collect-cold" => {
            let mut root: Option<PathBuf> = None;
            let mut source: Option<PathBuf> = None;
            let mut with_hashes = false;
            let mut i = 2;
            while i < args.len() {
                match args[i].as_str() {
                    "--root" if i + 1 < args.len() => {
                        root = Some(PathBuf::from(&args[i + 1]));
                        i += 2;
                    }
                    "--source" if i + 1 < args.len() => {
                        source = Some(PathBuf::from(&args[i + 1]));
                        i += 2;
                    }
                    "--hashes" => {
                        with_hashes = true;
                        i += 1;
                    }
                    other => {
                        eprintln!("unknown argument: {other}");
                        process::exit(2);
                    }
                }
            }
            let (Some(root), Some(source)) = (root, source) else {
                eprintln!("Usage: asv-core collect-cold --root <root> --source <source> [--hashes]");
                process::exit(2);
            };
            match collect_cold(&root, &source, with_hashes) {
                Ok(out) => println!("{}", serde_json::to_string(&out).unwrap()),
                Err(e) => {
                    eprintln!("{e}");
                    process::exit(1);
                }
            }
        }
        other => {
            eprintln!("Unknown subcommand: {other}");
            process::exit(2);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_codex_record_projection_scrubs_user_text_and_counts_tokens() {
        let raw = r#"{"timestamp":"2026-12-20T00:00:00Z","type":"event_msg","secret":"drop","payload":{"type":"user_message","message":"  <environment_context>private","extra":1}}"#;
        let Value::Object(obj) = serde_json::from_str(raw).unwrap() else {
            panic!("expected object");
        };
        let proj = project_codex_record(&obj);
        assert!(!proj.contains_key("secret"));
        let payload = proj.get("payload").unwrap().as_object().unwrap();
        assert_eq!(
            payload.get("message").unwrap().as_str().unwrap(),
            "<environment_context>"
        );
        assert!(!payload.contains_key("extra"));
    }

    #[test]
    fn test_zstd_streaming_projection_and_cold_collect() {
        let base_tmp = fs::canonicalize(env::temp_dir()).unwrap_or_else(|_| env::temp_dir());
        let dir = base_tmp.join(format!("asv_core_test_{}", process::id()));
        let _ = fs::remove_dir_all(&dir);
        let batch = dir.join("history/batch1");
        fs::create_dir_all(&batch).unwrap();

        let src_zst = batch.join("rollout.jsonl.zst");
        let line1 = r#"{"timestamp":"2026-12-20T01:00:00Z","type":"event_msg","payload":{"type":"token_count","info":{"in":10}}}"#;
        let line2 = r#"{"timestamp":"2026-12-20T01:00:01Z","type":"token_usage_record","payload":{"thread_id":"t1","usage":{"input_tokens":12,"output_tokens":5,"ignored":99}}}"#;
        let encoded = zstd::encode_all(format!("{line1}\n{line2}\n").as_bytes(), 3).unwrap();
        fs::write(&src_zst, encoded).unwrap();

        let dst_jsonl = dir.join("out/rollout.jsonl");
        let m = project_file_impl(&src_zst, &dst_jsonl, false).unwrap();
        assert_eq!(m.token_events, 1);
        let out_txt = fs::read_to_string(&dst_jsonl).unwrap();
        assert!(out_txt.contains(r#""input_tokens":12"#));
        assert!(!out_txt.contains(r#""ignored""#));

        let cold = collect_cold(&dir, &batch, true).unwrap();
        assert_eq!(cold.file_count, 1);
        assert!(cold.files[0].sha256.as_ref().unwrap().len() == 64);

        // Lockfile guard check
        fs::write(batch.join("active.lease"), b"1").unwrap();
        let err = collect_cold(&dir, &batch, false).err().unwrap();
        assert!(err.contains("worktree or lock/lease material is retained"));

        let _ = fs::remove_dir_all(&dir);
    }
}
