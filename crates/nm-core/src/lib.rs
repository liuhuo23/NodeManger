//! nm-core: 共享类型、模型、错误定义与工具函数。
//!
//! 该 crate 被 `nm-api`、`nm-master`、`nm-worker` 共同依赖，避免类型重复定义。

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use thiserror::Error;
use uuid::Uuid;

/// 节点唯一标识符。
pub type NodeId = String;

/// 节点在线状态。
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, Default)]
pub enum NodeStatus {
    /// 在线。
    #[default]
    Online,
    /// 离线。
    Offline,
    /// 未知状态（例如长时间未收到心跳）。
    Unknown,
}

/// 节点信息。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeInfo {
    pub id: NodeId,
    pub name: String,
    pub address: String,
    pub status: NodeStatus,
    pub last_heartbeat: DateTime<Utc>,
    pub metadata: serde_json::Value,
}

impl NodeInfo {
    /// 创建新节点，自动生成 UUID。
    pub fn new(name: impl Into<String>, address: impl Into<String>) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            name: name.into(),
            address: address.into(),
            status: NodeStatus::Online,
            last_heartbeat: Utc::now(),
            metadata: serde_json::Value::Null,
        }
    }

    /// 更新心跳时间为当前时间，并把状态设为在线。
    pub fn touch_heartbeat(&mut self) {
        self.last_heartbeat = Utc::now();
        self.status = NodeStatus::Online;
    }
}

/// 应用错误类型。
#[derive(Debug, Error)]
pub enum NmError {
    #[error("node not found: {0}")]
    NodeNotFound(NodeId),
    #[error("node already exists: {0}")]
    NodeAlreadyExists(NodeId),
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("internal error: {0}")]
    Internal(String),
}

/// 应用结果别名。
pub type Result<T> = std::result::Result<T, NmError>;

/// 单个数据条目。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataPayload {
    pub key: String,
    pub value: serde_json::Value,
}

/// 节点持有的同步数据。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NodeData {
    pub items: HashMap<String, serde_json::Value>,
}

impl NodeData {
    /// 合并数据条目到本地存储。
    pub fn merge(&mut self, items: Vec<DataPayload>) {
        for item in items {
            self.items.insert(item.key, item.value);
        }
    }
}

/// 网络接口信息。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NetworkInterfaceInfo {
    pub name: String,
    pub mac_address: String,
    pub ip_addresses: Vec<String>,
}

/// 系统基本信息。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemInfo {
    pub hostname: String,
    pub cpu_cores: usize,
    pub cpu_usage_percent: f32,
    pub total_memory_mb: u64,
    pub used_memory_mb: u64,
    pub total_disk_mb: u64,
    pub used_disk_mb: u64,
    pub network_interfaces: Vec<NetworkInterfaceInfo>,
}

impl SystemInfo {
    /// 收集当前机器的系统信息。
    ///
    /// # Panics
    /// 不会 panic，但如果某些信息不可获取会填入默认值。
    pub fn collect() -> Self {
        use sysinfo::{Disks, Networks, System};

        let mut sys = System::new_all();
        sys.refresh_all();

        let hostname = System::host_name().unwrap_or_else(|| "unknown".to_string());
        let cpu_cores = sys.cpus().len();
        let cpu_usage_percent = sys.global_cpu_usage();

        // sysinfo 0.39 中 memory 返回字节。
        let total_memory_mb = sys.total_memory() / 1024 / 1024;
        let used_memory_mb = sys.used_memory() / 1024 / 1024;

        let disks = Disks::new_with_refreshed_list();
        let mut total_disk = 0u64;
        let mut used_disk = 0u64;
        for disk in disks.list() {
            total_disk += disk.total_space();
            used_disk += disk.total_space().saturating_sub(disk.available_space());
        }

        let networks = Networks::new_with_refreshed_list();
        let mut network_interfaces = Vec::new();
        for (name, network) in networks.iter() {
            network_interfaces.push(NetworkInterfaceInfo {
                name: name.clone(),
                mac_address: network.mac_address().to_string(),
                ip_addresses: Vec::new(),
            });
        }

        // 补充本地 IP 到第一个回环/本地接口，或新增一个条目。
        if let Ok(ip) = local_ip_address::local_ip() {
            let ip_str = ip.to_string();
            if let Some(iface) = network_interfaces.iter_mut().find(|i| {
                !i.name.starts_with("docker") && !i.name.starts_with("veth") && !i.name.starts_with("br-")
            }) {
                iface.ip_addresses.push(ip_str);
            } else {
                network_interfaces.push(NetworkInterfaceInfo {
                    name: "default".to_string(),
                    mac_address: "00:00:00:00:00:00".to_string(),
                    ip_addresses: vec![ip_str],
                });
            }
        }

        Self {
            hostname,
            cpu_cores,
            cpu_usage_percent,
            total_memory_mb,
            used_memory_mb,
            total_disk_mb: total_disk / 1024 / 1024,
            used_disk_mb: used_disk / 1024 / 1024,
            network_interfaces,
        }
    }
}
