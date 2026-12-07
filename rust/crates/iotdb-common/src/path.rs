// Ported from: iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/path/PartialPath.java#PartialPath

use std::fmt;

use tsfile::path::split_path_to_nodes;
use tsfile::DeviceID;

use crate::status::{IoTDBError, Result, TSStatusCode};

/// Hierarchical IoTDB tree path (`PartialPath.java`), supporting `*` and `**` wildcards.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartialPath {
    nodes: Vec<String>,
}

impl PartialPath {
    pub fn parse(path: &str) -> Result<Self> {
        let nodes = split_path_to_nodes(path)
            .map_err(|e| IoTDBError::status(TSStatusCode::IllegalPath, e.to_string()))?;
        if nodes.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalPath,
                "empty PartialPath",
            ));
        }
        Ok(Self { nodes })
    }

    pub fn from_nodes(nodes: Vec<String>) -> Result<Self> {
        if nodes.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalPath,
                "empty PartialPath",
            ));
        }
        Ok(Self { nodes })
    }

    #[inline]
    pub fn nodes(&self) -> &[String] {
        &self.nodes
    }

    #[inline]
    pub fn node_length(&self) -> usize {
        self.nodes.len()
    }

    /// Returns the last node (measurement name for a full series path).
    #[inline]
    pub fn measurement(&self) -> &str {
        self.nodes.last().map(String::as_str).unwrap_or("")
    }

    /// Returns the device prefix path (`nodes[..len-1]`), or `None` if length < 2.
    pub fn device_path(&self) -> Option<Self> {
        if self.nodes.len() < 2 {
            return None;
        }
        Some(Self {
            nodes: self.nodes[..self.nodes.len() - 1].to_vec(),
        })
    }

    /// Converts the device prefix to a `tsfile::DeviceID`.
    pub fn device_id(&self) -> Result<DeviceID> {
        let dev = self.device_path().ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::IllegalPath,
                format!("path '{self}' has no device prefix"),
            )
        })?;
        Ok(DeviceID::from_path_str(&dev.to_string())?)
    }

    /// Appends a single child node and returns the new `PartialPath`.
    pub fn concat_node(&self, node: impl Into<String>) -> Self {
        let mut nodes = self.nodes.clone();
        nodes.push(node.into());
        Self { nodes }
    }

    #[inline]
    pub fn has_wildcard(&self) -> bool {
        self.nodes.iter().any(|n| n == "*" || n == "**")
    }

    /// Matches a concrete target path against `self` (supporting `*` single-level and `**` multi-level wildcards).
    pub fn match_full_path(&self, target: &PartialPath) -> bool {
        match_nodes(&self.nodes, &target.nodes)
    }
}

fn match_nodes(pattern: &[String], target: &[String]) -> bool {
    match (pattern.first(), target.first()) {
        (None, None) => true,
        (Some(p), _) if p == "**" => {
            // `**` matches 0 or more nodes.
            match_nodes(&pattern[1..], target)
                || (!target.is_empty() && match_nodes(pattern, &target[1..]))
        }
        (Some(p), Some(t)) if p == "*" || p == t => match_nodes(&pattern[1..], &target[1..]),
        _ => false,
    }
}

impl fmt::Display for PartialPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, n) in self.nodes.iter().enumerate() {
            if i > 0 {
                f.write_str(".")?;
            }
            f.write_str(n)?;
        }
        Ok(())
    }
}
