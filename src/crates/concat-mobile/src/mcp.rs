// SPDX-License-Identifier: AGPL-3.0-or-later
// SPDX-FileCopyrightText: 2026 Jareer Abdullah and Concat contributors

//! MCP backend for the mobile editor API.
//!
//! This exposes the same MCP tools over HTTP while reusing the in-process
//! [`concat_api::Api`] instance owned by [`crate::api::EditorApi`]. Write
//! requests can be confined to an allowlist of writable roots.

use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};

use concat_api::{Api, ApiError, ErrorCode, Request, Response};
use serde_json::{json, Value};

use concat_mcp::Backend;

/// MCP backend that dispatches requests to a shared in-process API.
pub(crate) struct SharedApiBackend {
    api: Arc<Mutex<Api>>,
    writable_roots: Vec<PathBuf>,
}

impl SharedApiBackend {
    /// Creates a backend over a shared API.
    ///
    /// When `writable_roots` is empty, no extra write confinement is applied by
    /// this backend (the underlying API may still enforce its own roots).
    pub(crate) fn new(api: Arc<Mutex<Api>>, writable_roots: Vec<PathBuf>) -> Self {
        Self { api, writable_roots }
    }

    fn enforce_write_roots(&self, request: &Request) -> Result<(), ApiError> {
        if self.writable_roots.is_empty() {
            return Ok(());
        }
        for path in writable_paths(request) {
            ensure_allowed_path(path, &self.writable_roots)?;
        }
        Ok(())
    }
}

impl Backend for SharedApiBackend {
    fn call(&mut self, request: Request) -> Result<Value, ApiError> {
        self.enforce_write_roots(&request)?;
        let mut api = self
            .api
            .lock()
            .map_err(|_| ApiError::failed("the editor API lock was poisoned"))?;
        match api.dispatch(request) {
            Response::Result(reply) => serde_json::to_value(&reply)
                .map_err(|error| ApiError::failed(format!("the reply did not encode: {error}"))),
            Response::Error(error) => Err(error),
        }
    }

    fn describe(&self) -> Value {
        let roots: Vec<String> = self
            .writable_roots
            .iter()
            .map(|root| root.display().to_string())
            .collect();
        json!({ "mode": "mobile", "writesUnder": roots })
    }
}

fn writable_paths(request: &Request) -> Vec<&str> {
    match request {
        Request::ProjectCreate { location, .. } => vec![location.as_str()],
        Request::TemplateInstantiate { location, .. } => vec![location.as_str()],
        Request::ExportRun { spec, .. } => vec![spec.output.as_str()],
        Request::PreviewFrame {
            output: Some(output),
            ..
        } => vec![output.as_str()],
        Request::ProjectCover {
            output: Some(output),
            ..
        } => vec![output.as_str()],
        _ => Vec::new(),
    }
}

fn ensure_allowed_path(path: &str, roots: &[PathBuf]) -> Result<(), ApiError> {
    let raw = PathBuf::from(path);
    if raw
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(ApiError::new(
            ErrorCode::Refused,
            format!("path is not allowed by MCP writable roots: {path}"),
        ));
    }

    let absolute = if raw.is_absolute() {
        raw
    } else {
        std::env::current_dir()
            .map_err(|error| ApiError::failed(format!("could not resolve current directory: {error}")))?
            .join(raw)
    };
    let normalized = normalize_absolute(&absolute);
    let allowed = roots.iter().any(|root| {
        let root = if root.is_absolute() {
            root.clone()
        } else {
            std::env::current_dir()
                .map(|cwd| cwd.join(root))
                .unwrap_or_else(|_| root.clone())
        };
        let root = normalize_absolute(&root);
        path_within(&normalized, &root)
    });
    if allowed {
        Ok(())
    } else {
        Err(ApiError::new(
            ErrorCode::Refused,
            format!("path is not allowed by MCP writable roots: {path}"),
        ))
    }
}

fn normalize_absolute(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn path_within(path: &Path, root: &Path) -> bool {
    path == root || path.starts_with(root)
}

#[cfg(test)]
mod tests {
    use super::*;
    use concat_api::{Api, Request, VideoSettings};
    use std::sync::Arc;

    fn mk_api() -> Arc<Mutex<Api>> {
        Arc::new(Mutex::new(Api::new(Arc::new(|_| {})).expect("api")))
    }

    #[test]
    fn describes_mobile_mode() {
        let backend = SharedApiBackend::new(mk_api(), vec![PathBuf::from("/tmp")]);
        let desc = Backend::describe(&backend);
        assert_eq!(desc["mode"], "mobile");
    }

    #[test]
    fn rejects_write_outside_roots() {
        let mut backend = SharedApiBackend::new(mk_api(), vec![PathBuf::from("/allowed")]);
        let request = Request::ProjectCreate {
            location: "/elsewhere".to_owned(),
            name: "x".to_owned(),
            video: VideoSettings::default(),
        };
        let err = backend.call(request).expect_err("should refuse");
        assert_eq!(err.code, ErrorCode::Refused);
    }

    #[test]
    fn rejects_parent_dir_escape() {
        let mut backend = SharedApiBackend::new(mk_api(), vec![PathBuf::from("/allowed")]);
        let request = Request::ProjectCreate {
            location: "/allowed/../elsewhere".to_owned(),
            name: "x".to_owned(),
            video: VideoSettings::default(),
        };
        let err = backend.call(request).expect_err("should refuse");
        assert_eq!(err.code, ErrorCode::Refused);
    }

    #[test]
    fn allows_write_inside_roots() {
        let mut backend = SharedApiBackend::new(mk_api(), vec![PathBuf::from("/tmp")]);
        let request = Request::ProjectCreate {
            location: "/tmp".to_owned(),
            name: "ok".to_owned(),
            video: VideoSettings::default(),
        };
        // This may fail for reasons other than confinement (e.g. path doesn't exist),
        // but it must NOT fail with our confinement refusal.
        match backend.call(request) {
            Ok(_) => {}
            Err(err) => assert_ne!(err.code, ErrorCode::Refused, "{err:?}"),
        }
    }
}
