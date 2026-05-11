//! The workspace mount config — a TOML of `mountpoint -> resource spec` that the CLI can load with
//! `--config <file>` instead of (or alongside) repeated `--mount /path=spec` flags.
//!
//! The spec strings are exactly what `--mount` takes (`ram`, `disk:/host/root`, `s3:bucket[/prefix]`,
//! `github:owner/repo[@ref]`, `lakehouse:<spice-url>`, `ferrousgate:<gate-url>`, `mem:<mem-server-url>`
//! — per the build's features); the binary's `build_resource` turns each into a [`crate::Resource`].
//! See `workspace.example.toml`.

use crate::Result;
use serde::Deserialize;
use std::collections::BTreeMap;

/// A workspace's mount table, as loaded from a `[mounts]` TOML table (`"/work" = "ram"`).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct WorkspaceConfig {
    /// `mountpoint -> resource spec`. The spec is what `agentvfs --mount /p=<spec>` accepts; it's a
    /// `BTreeMap` so iteration order is the path order (parents before children, which `Workspace`
    /// doesn't require but keeps `--config` deterministic).
    #[serde(default)]
    pub mounts: BTreeMap<String, String>,
}

impl WorkspaceConfig {
    /// Parse a workspace config from TOML text.
    pub fn from_toml(s: &str) -> Result<Self> {
        toml::from_str(s).map_err(|e| anyhow::anyhow!("parsing workspace config: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::WorkspaceConfig;

    #[test]
    fn parses_a_mounts_table() {
        let cfg = WorkspaceConfig::from_toml(
            r#"
            [mounts]
            "/work" = "ram"
            "/repo" = "disk:/abs/host/dir"
            "#,
        )
        .expect("parse");
        assert_eq!(cfg.mounts.len(), 2);
        assert_eq!(cfg.mounts.get("/work").map(String::as_str), Some("ram"));
        assert_eq!(
            cfg.mounts.get("/repo").map(String::as_str),
            Some("disk:/abs/host/dir")
        );
    }

    #[test]
    fn empty_config_is_no_mounts() {
        assert!(WorkspaceConfig::from_toml("")
            .expect("parse")
            .mounts
            .is_empty());
        assert!(WorkspaceConfig::from_toml("[mounts]\n")
            .expect("parse")
            .mounts
            .is_empty());
    }
}
