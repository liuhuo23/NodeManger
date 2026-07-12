//! nm-api: 定义 Master/Worker 之间通信的 API 路由、请求 DTO 与响应 DTO。
//!
//! 路由常量统一放在 [`routes`] 模块，便于两端保持一致。

use nm_core::{NodeData, NodeId, NodeInfo, NodeStatus};
use serde::{Deserialize, Serialize};

/// API 版本前缀。
pub const API_VERSION: &str = "/api/v1";

/// API 路由常量。
pub mod routes {
    /// /nodes
    pub const NODES: &str = "/nodes";
    /// /register
    pub const REGISTER: &str = "/register";
    /// /heartbeat
    pub const HEARTBEAT: &str = "/heartbeat";
    /// /data
    pub const DATA: &str = "/data";
    /// /tasks
    pub const TASKS: &str = "/tasks";
    /// /ack
    pub const ACK: &str = "/ack";
}

/// 注册节点请求。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterNodeRequest {
    pub name: String,
    pub address: String,
}

/// 注册节点响应。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterNodeResponse {
    pub id: NodeId,
    pub token: String,
}

/// 心跳请求。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeartbeatRequest {
    pub status: NodeStatus,
    pub system: nm_core::SystemInfo,
    pub metadata: serde_json::Value,
}

/// 心跳响应。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeartbeatResponse {
    pub accepted: bool,
}

/// 节点列表响应。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeListResponse {
    pub nodes: Vec<NodeInfo>,
}

/// 节点详情响应。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeDetailResponse {
    pub node: NodeInfo,
    pub data: NodeData,
}

/// 任务状态。
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
pub enum TaskStatus {
    /// 待执行。
    #[default]
    Pending,
    /// 执行中。
    Running,
    /// 已完成。
    Completed,
    /// 失败。
    Failed,
}

/// 任务信息。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskInfo {
    pub id: String,
    pub node_id: NodeId,
    pub kind: String,
    pub payload: serde_json::Value,
    pub status: TaskStatus,
    pub result: serde_json::Value,
    pub created_at: String,
    pub updated_at: String,
}

/// 创建任务请求。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTaskRequest {
    pub kind: String,
    pub payload: serde_json::Value,
}

/// 创建任务响应。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTaskResponse {
    pub task: TaskInfo,
}

/// 任务列表响应。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskListResponse {
    pub tasks: Vec<TaskInfo>,
}

/// 回执任务请求。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AckTaskRequest {
    pub status: TaskStatus,
    pub result: serde_json::Value,
}

/// 回执任务响应。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AckTaskResponse {
    pub task: TaskInfo,
}

/// 同步数据请求。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncDataRequest {
    pub items: Vec<nm_core::DataPayload>,
}

/// 同步数据响应。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncDataResponse {
    pub synced: usize,
}
