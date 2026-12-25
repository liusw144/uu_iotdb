// Ported from:
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/udf/service/UDFClassLoaderManager.java
//! Apache IoTDB 2.0.12 plugin host: lazy JVM runtime discovery, isolated JAR classloader scopes,
//! and Arrow IPC columnar zero-copy batch bridge for UDF / Trigger / Pipe plugins.

pub mod ainode;
pub mod bridge;
pub mod jvm;
pub mod pipe;
pub mod pipe_protocol;
pub mod subscription;
pub mod trigger;
pub mod udf;

pub use ainode::{
    AINodeBackend, AINodeInfo, AINodeManager, AINodeStatus, BuiltinForecastBackend,
    ForecastTimeCalculator, InferenceRequest, InferenceResult, ModelCategory, ModelMeta,
    ModelStatus,
};
pub use bridge::{
    decode_batch_ipc, encode_batch_ipc, ColumnarBatchBridge, PluginExecutor, PluginRegistry,
};
pub use jvm::{
    discover_java_runtime, ClassLoaderScope, JavaRuntimeInfo, JvmHostConfig,
    PluginClassLoaderManager, PluginKind, RegisteredPluginJar,
};
pub use pipe::{
    fast_wildcard_match_pattern, CommitProgressIndex, DoNothingProcessor, PathFilterProcessor,
    PipeBackoffState, PipeEvent, PipeManager, PipeMeta, PipeProcessor, PipeRuntimePolicy, PipeSink,
    PipeSource, PipeStatus,
};
pub use pipe_protocol::{
    chunk_tsfile_into_frames, PipePayload, PipeRequestType, PipeSyncReceiver, PipeTransferFrame,
    PIPE_TRANSFER_VERSION_1,
};
pub use subscription::{
    ConsumerGroupMeta, SubscriptionBroker, SubscriptionInfo, TopicFormat, TopicMeta,
};
pub use trigger::{
    FailureStrategy, TriggerEvent, TriggerHandler, TriggerManager, TriggerMetadata, TriggerType,
};
pub use udf::{UdfManager, UdfMetadata, UdfModel, UdfType};
