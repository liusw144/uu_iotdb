// Ported from:
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/udf/service/UDFClassLoaderManager.java

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

/// Category of isolated IoTDB extension plugin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum PluginKind {
    Udf,
    Trigger,
    Pipe,
}

impl PluginKind {
    pub fn ext_subdir(self) -> &'static str {
        match self {
            PluginKind::Udf => "udf",
            PluginKind::Trigger => "trigger",
            PluginKind::Pipe => "pipe",
        }
    }
}

/// Configuration for the lazy JVM plugin host.
#[derive(Debug, Clone)]
pub struct JvmHostConfig {
    pub ext_root: PathBuf,
    pub max_heap_mb: usize,
    pub java_home_override: Option<PathBuf>,
}

impl JvmHostConfig {
    pub fn new(ext_root: impl Into<PathBuf>) -> Self {
        Self {
            ext_root: ext_root.into(),
            max_heap_mb: 512,
            java_home_override: None,
        }
    }
}

/// Discovered local JVM runtime metadata (`JAVA_HOME` + shared library path).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JavaRuntimeInfo {
    pub java_home: PathBuf,
    pub jvm_lib_path: Option<PathBuf>,
}

/// Lazily discovers the installed JDK/JRE from `override_home` or `JAVA_HOME`.
pub fn discover_java_runtime(override_home: Option<&Path>) -> Option<JavaRuntimeInfo> {
    let java_home = override_home
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("JAVA_HOME").map(PathBuf::from))?;
    if !java_home.exists() {
        return None;
    }
    let candidates = [
        java_home.join("bin").join("server").join("jvm.dll"),
        java_home
            .join("jre")
            .join("bin")
            .join("server")
            .join("jvm.dll"),
        java_home.join("lib").join("server").join("libjvm.so"),
        java_home.join("lib").join("server").join("libjvm.dylib"),
    ];
    let jvm_lib_path = candidates.into_iter().find(|p| p.exists());
    Some(JavaRuntimeInfo {
        java_home,
        jvm_lib_path,
    })
}

/// Metadata for a registered plugin JAR inside an isolated classloader scope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisteredPluginJar {
    pub plugin_name: String,
    pub kind: PluginKind,
    pub class_name: String,
    pub jar_path: PathBuf,
    pub scope_id: u64,
}

/// Logical isolated `URLClassLoader` scope bound to one plugin kind + JAR set.
#[derive(Debug, Clone)]
pub struct ClassLoaderScope {
    pub scope_id: u64,
    pub kind: PluginKind,
    pub root_dir: PathBuf,
    pub jars: Vec<PathBuf>,
}

/// Manages isolated plugin classloader scopes (`ext/udf`, `ext/trigger`, `ext/pipe`)
/// and lazy JVM initialization.
pub struct PluginClassLoaderManager {
    config: JvmHostConfig,
    runtime: RwLock<Option<JavaRuntimeInfo>>,
    next_scope_id: RwLock<u64>,
    plugins: RwLock<BTreeMap<(PluginKind, String), RegisteredPluginJar>>,
}

impl PluginClassLoaderManager {
    pub fn open(config: JvmHostConfig) -> Result<Self> {
        for kind in [PluginKind::Udf, PluginKind::Trigger, PluginKind::Pipe] {
            let dir = config.ext_root.join(kind.ext_subdir());
            fs::create_dir_all(&dir).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("create plugin dir {}: {e}", dir.display()),
                )
            })?;
        }
        Ok(Self {
            config,
            runtime: RwLock::new(None),
            next_scope_id: RwLock::new(1),
            plugins: RwLock::new(BTreeMap::new()),
        })
    }

    /// Lazily resolves and caches the host JVM runtime on first call.
    pub fn ensure_jvm_discovered(&self) -> Option<JavaRuntimeInfo> {
        if let Some(ref rt) = *self.runtime.read() {
            return Some(rt.clone());
        }
        let discovered = discover_java_runtime(self.config.java_home_override.as_deref());
        if let Some(ref rt) = discovered {
            *self.runtime.write() = Some(rt.clone());
        }
        discovered
    }

    pub fn ext_dir(&self, kind: PluginKind) -> PathBuf {
        self.config.ext_root.join(kind.ext_subdir())
    }

    /// Registers a plugin JAR into its isolated `PluginKind` scope.
    pub fn register_jar(
        &self,
        kind: PluginKind,
        plugin_name: impl Into<String>,
        class_name: impl Into<String>,
        jar_path: impl AsRef<Path>,
    ) -> Result<RegisteredPluginJar> {
        let plugin_name = plugin_name.into();
        let class_name = class_name.into();
        let jar_path = jar_path.as_ref().to_path_buf();

        if !jar_path.exists() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("plugin jar not found: {}", jar_path.display()),
            ));
        }

        let key = (kind, plugin_name.to_ascii_lowercase());
        let mut guard = self.plugins.write();
        if guard.contains_key(&key) {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("plugin '{plugin_name}' already registered in {kind:?} scope"),
            ));
        }

        let mut id_guard = self.next_scope_id.write();
        let scope_id = *id_guard;
        *id_guard += 1;

        let entry = RegisteredPluginJar {
            plugin_name,
            kind,
            class_name,
            jar_path,
            scope_id,
        };
        guard.insert(key, entry.clone());
        Ok(entry)
    }

    pub fn unregister_jar(&self, kind: PluginKind, plugin_name: &str) -> Result<()> {
        let key = (kind, plugin_name.to_ascii_lowercase());
        if self.plugins.write().remove(&key).is_none() {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("plugin '{plugin_name}' not found in {kind:?} scope"),
            ));
        }
        Ok(())
    }

    pub fn resolve(&self, kind: PluginKind, plugin_name: &str) -> Option<RegisteredPluginJar> {
        let key = (kind, plugin_name.to_ascii_lowercase());
        self.plugins.read().get(&key).cloned()
    }

    pub fn list(&self, kind: PluginKind) -> Vec<RegisteredPluginJar> {
        self.plugins
            .read()
            .values()
            .filter(|p| p.kind == kind)
            .cloned()
            .collect()
    }

    pub fn scope_for(&self, kind: PluginKind, plugin_name: &str) -> Option<ClassLoaderScope> {
        let reg = self.resolve(kind, plugin_name)?;
        Some(ClassLoaderScope {
            scope_id: reg.scope_id,
            kind,
            root_dir: self.ext_dir(kind),
            jars: vec![reg.jar_path],
        })
    }
}
