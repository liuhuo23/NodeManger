//! SQLite 持久化层。
//!
//! 提供节点、令牌、节点数据的增删改查，所有阻塞调用都通过
//! `tokio_rusqlite::Connection` 放到独立线程执行。

use chrono::{DateTime, Utc};
use nm_api::{TaskInfo, TaskStatus};
use nm_core::{DataPayload, NodeData, NodeId, NodeInfo, NodeStatus};
use rusqlite::params;
use std::path::Path;
use tokio_rusqlite::Connection;

/// 数据库连接包装。
#[derive(Clone)]
pub struct Db {
    conn: Connection,
}

fn db_err(e: impl std::fmt::Display) -> nm_core::NmError {
    nm_core::NmError::Internal(e.to_string())
}

fn tokio_err(e: tokio_rusqlite::Error<nm_core::NmError>) -> nm_core::NmError {
    match e {
        tokio_rusqlite::Error::Error(err) => err,
        tokio_rusqlite::Error::ConnectionClosed => {
            nm_core::NmError::Internal("database connection closed".to_string())
        }
        _ => nm_core::NmError::Internal("database operation failed".to_string()),
    }
}

impl Db {
    /// 打开数据库并初始化表结构。
    pub async fn open<P: AsRef<Path>>(path: P) -> nm_core::Result<Self> {
        let conn = Connection::open(path).await.map_err(db_err)?;
        conn.call(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS tokens (
                    token TEXT PRIMARY KEY,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS nodes (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL UNIQUE,
                    address TEXT NOT NULL,
                    status TEXT NOT NULL,
                    last_heartbeat TEXT NOT NULL,
                    metadata TEXT NOT NULL DEFAULT '{}'
                );
                CREATE TABLE IF NOT EXISTS node_data (
                    node_id TEXT NOT NULL,
                    key TEXT NOT NULL,
                    value TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (node_id, key),
                    FOREIGN KEY (node_id) REFERENCES nodes(id) ON DELETE CASCADE
                );
                CREATE TABLE IF NOT EXISTS tasks (
                    id TEXT PRIMARY KEY,
                    node_id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    result TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    FOREIGN KEY (node_id) REFERENCES nodes(id) ON DELETE CASCADE
                );
                PRAGMA foreign_keys = ON;"
            )
            .map_err(db_err)
        })
        .await
        .map_err(tokio_err)?;
        Ok(Self { conn })
    }

    /// 创建注册令牌。
    pub async fn create_token(&self, token: &str) -> nm_core::Result<()> {
        let token = token.to_string();
        let now = Utc::now().to_rfc3339();
        self.conn
            .call(move |conn| {
                conn.execute(
                    "INSERT INTO tokens (token, created_at) VALUES (?1, ?2)",
                    params![token, now],
                )
                .map_err(db_err)?;
                Ok(())
            })
            .await
            .map_err(tokio_err)?;
        Ok(())
    }

    /// 判断令牌是否存在。
    pub async fn token_exists(&self, token: &str) -> nm_core::Result<bool> {
        let token = token.to_string();
        let found = self
            .conn
            .call(move |conn| {
                let mut stmt = conn.prepare("SELECT 1 FROM tokens WHERE token = ?1").map_err(db_err)?;
                let mut rows = stmt.query(params![token]).map_err(db_err)?;
                Ok(rows.next().map_err(db_err)?.is_some())
            })
            .await
            .map_err(tokio_err)?;
        Ok(found)
    }

    /// 删除/吊销令牌。
    pub async fn delete_token(&self, token: &str) -> nm_core::Result<bool> {
        let token = token.to_string();
        let deleted = self
            .conn
            .call(move |conn| {
                conn.execute("DELETE FROM tokens WHERE token = ?1", params![token]).map_err(db_err)
            })
            .await
            .map_err(tokio_err)?;
        Ok(deleted > 0)
    }

    /// 插入节点。
    pub async fn create_node(&self, node: &NodeInfo) -> nm_core::Result<()> {
        let node = node.clone();
        let metadata = serde_json::to_string(&node.metadata).unwrap_or_default();
        self.conn
            .call(move |conn| {
                let result = conn.execute(
                    "INSERT INTO nodes (id, name, address, status, last_heartbeat, metadata)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        node.id,
                        node.name,
                        node.address,
                        serde_json::to_string(&node.status).unwrap_or_default(),
                        node.last_heartbeat.to_rfc3339(),
                        metadata
                    ],
                );
                match result {
                    Ok(_) => Ok(()),
                    Err(rusqlite::Error::SqliteFailure(code, _))
                        if code.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE =>
                    {
                        Err(nm_core::NmError::NodeAlreadyExists(node.name.clone()))
                    }
                    Err(e) => Err(db_err(e)),
                }
            })
            .await
            .map_err(tokio_err)?;
        Ok(())
    }

    /// 列出所有节点。
    pub async fn list_nodes(&self) -> nm_core::Result<Vec<NodeInfo>> {
        let nodes = self
            .conn
            .call(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, name, address, status, last_heartbeat, metadata FROM nodes",
                ).map_err(db_err)?;
                let rows = stmt.query_map([], |row| {
                    let status: String = row.get(3)?;
                    let last_heartbeat: String = row.get(4)?;
                    let metadata: String = row.get(5)?;
                    Ok(NodeInfo {
                        id: row.get(0)?,
                        name: row.get(1)?,
                        address: row.get(2)?,
                        status: serde_json::from_str(&status).unwrap_or(NodeStatus::Unknown),
                        last_heartbeat: DateTime::parse_from_rfc3339(&last_heartbeat,
                        )
                        .map(|dt| dt.with_timezone(&Utc))
                        .unwrap_or_else(|_| Utc::now()),
                        metadata: serde_json::from_str(&metadata).unwrap_or(serde_json::Value::Null),
                    })
                }).map_err(db_err)?;
                rows.collect::<Result<_, _>>().map_err(db_err)
            })
            .await
            .map_err(tokio_err)?;
        Ok(nodes)
    }

    /// 获取单个节点。
    pub async fn get_node(&self, id: &NodeId) -> nm_core::Result<Option<NodeInfo>> {
        let id = id.clone();
        let node = self
            .conn
            .call(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, name, address, status, last_heartbeat, metadata FROM nodes WHERE id = ?1",
                ).map_err(db_err)?;
                let mut rows = stmt.query_map(params![id], |row| {
                    let status: String = row.get(3)?;
                    let last_heartbeat: String = row.get(4)?;
                    let metadata: String = row.get(5)?;
                    Ok(NodeInfo {
                        id: row.get(0)?,
                        name: row.get(1)?,
                        address: row.get(2)?,
                        status: serde_json::from_str(&status).unwrap_or(NodeStatus::Unknown),
                        last_heartbeat: DateTime::parse_from_rfc3339(&last_heartbeat,
                        )
                        .map(|dt| dt.with_timezone(&Utc))
                        .unwrap_or_else(|_| Utc::now()),
                        metadata: serde_json::from_str(&metadata).unwrap_or(serde_json::Value::Null),
                    })
                }).map_err(db_err)?;
                rows.next().transpose().map_err(db_err)
            })
            .await
            .map_err(tokio_err)?;
        Ok(node)
    }

    /// 删除节点。
    pub async fn delete_node(&self, id: &NodeId) -> nm_core::Result<bool> {
        let id = id.clone();
        let deleted = self
            .conn
            .call(move |conn| {
                conn.execute("DELETE FROM nodes WHERE id = ?1", params![id])
                    .map_err(db_err)
            })
            .await
            .map_err(tokio_err)?;
        Ok(deleted > 0)
    }

    /// 更新节点心跳与状态。
    pub async fn update_heartbeat(
        &self,
        id: &NodeId,
        status: NodeStatus,
        metadata: serde_json::Value,
    ) -> nm_core::Result<()> {
        let id = id.clone();
        let status = serde_json::to_string(&status).unwrap_or_default();
        let metadata = serde_json::to_string(&metadata).unwrap_or_default();
        let now = Utc::now().to_rfc3339();
        self.conn
            .call(move |conn| {
                conn.execute(
                    "UPDATE nodes SET status = ?1, last_heartbeat = ?2, metadata = ?3 WHERE id = ?4",
                    params![status, now, metadata, id],
                )
                .map_err(db_err)?;
                Ok(())
            })
            .await
            .map_err(tokio_err)?;
        Ok(())
    }

    /// 仅更新节点状态，不修改 last_heartbeat 与 metadata。
    pub async fn update_node_status(
        &self,
        id: &NodeId,
        status: NodeStatus,
    ) -> nm_core::Result<()> {
        let id = id.clone();
        let status = serde_json::to_string(&status).unwrap_or_default();
        self.conn
            .call(move |conn| {
                conn.execute(
                    "UPDATE nodes SET status = ?1 WHERE id = ?2",
                    params![status, id],
                )
                .map_err(db_err)?;
                Ok(())
            })
            .await
            .map_err(tokio_err)?;
        Ok(())
    }

    /// 同步节点数据（合并）。
    pub async fn sync_node_data(
        &self,
        id: &NodeId,
        items: Vec<DataPayload>,
    ) -> nm_core::Result<usize> {
        let id_for_insert = id.clone();
        let id_for_count = id.clone();
        let now = Utc::now().to_rfc3339();
        self.conn
            .call(move |conn| {
                let tx = conn.transaction().map_err(db_err)?;
                for item in items {
                    let value = serde_json::to_string(&item.value).unwrap_or_default();
                    tx.execute(
                        "INSERT INTO node_data (node_id, key, value, updated_at)
                         VALUES (?1, ?2, ?3, ?4)
                         ON CONFLICT(node_id, key) DO UPDATE SET
                             value = excluded.value,
                             updated_at = excluded.updated_at",
                        params![id_for_insert, item.key, value, now],
                    ).map_err(db_err)?;
                }
                tx.commit().map_err(db_err)?;
                Ok(())
            })
            .await
            .map_err(tokio_err)?;

        let count = self
            .conn
            .call(move |conn| {
                let mut stmt = conn.prepare("SELECT COUNT(*) FROM node_data WHERE node_id = ?1").map_err(db_err)?;
                let count: i64 = stmt.query_row(params![id_for_count], |row| row.get(0)).map_err(db_err)?;
                Ok(count as usize)
            })
            .await
            .map_err(tokio_err)?;
        Ok(count)
    }

    /// 获取节点数据。
    pub async fn get_node_data(&self, id: &NodeId) -> nm_core::Result<NodeData> {
        let id = id.clone();
        let items = self
            .conn
            .call(move |conn| {
                let mut stmt =
                    conn.prepare("SELECT key, value FROM node_data WHERE node_id = ?1").map_err(db_err)?;
                let rows = stmt.query_map(params![id], |row| {
                    let key: String = row.get(0)?;
                    let value: String = row.get(1)?;
                    Ok((key, value))
                }).map_err(db_err)?;
                rows.collect::<Result<Vec<_>, _>>().map_err(db_err)
            })
            .await
            .map_err(tokio_err)?;

        let mut data = NodeData::default();
        for (key, value) in items {
            if let Ok(v) = serde_json::from_str(&value) {
                data.items.insert(key, v);
            }
        }
        Ok(data)
    }

    /// 创建任务。
    pub async fn create_task(
        &self,
        node_id: &NodeId,
        kind: &str,
        payload: &serde_json::Value,
    ) -> nm_core::Result<TaskInfo> {
        let task_id = uuid::Uuid::new_v4().to_string();
        let task_id_for_insert = task_id.clone();
        let node_id = node_id.clone();
        let kind = kind.to_string();
        let payload_str = serde_json::to_string(payload).unwrap_or_default();
        let now = Utc::now().to_rfc3339();
        let created_at = now.clone();
        let updated_at = now.clone();

        let node_id_fallback = node_id.clone();
        let kind_fallback = kind.clone();
        let payload_fallback = payload.clone();
        let created_at_fallback = created_at.clone();
        let updated_at_fallback = updated_at.clone();

        self.conn
            .call(move |conn| {
                conn.execute(
                    "INSERT INTO tasks (id, node_id, kind, payload, status, result, created_at, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    params![
                        task_id_for_insert,
                        node_id,
                        kind,
                        payload_str,
                        serde_json::to_string(&TaskStatus::Pending).unwrap_or_default(),
                        "{}",
                        created_at,
                        updated_at
                    ],
                )
                .map_err(db_err)?;
                Ok(())
            })
            .await
            .map_err(tokio_err)?;

        self.get_task(&task_id).await.map_or_else(
            |_| Ok(TaskInfo {
                id: task_id,
                node_id: node_id_fallback,
                kind: kind_fallback,
                payload: payload_fallback,
                status: TaskStatus::Pending,
                result: serde_json::json!({}),
                created_at: created_at_fallback,
                updated_at: updated_at_fallback,
            }),
            Ok,
        )
    }

    /// 获取任务。
    pub async fn get_task(&self, task_id: &str) -> nm_core::Result<TaskInfo> {
        let task_id = task_id.to_string();
        let task = self
            .conn
            .call(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, node_id, kind, payload, status, result, created_at, updated_at
                     FROM tasks WHERE id = ?1",
                ).map_err(db_err)?;
                let mut rows = stmt.query_map(params![task_id], |row| {
                    let status: String = row.get(4)?;
                    let payload: String = row.get(3)?;
                    let result: String = row.get(5)?;
                    Ok(TaskInfo {
                        id: row.get(0)?,
                        node_id: row.get(1)?,
                        kind: row.get(2)?,
                        payload: serde_json::from_str(&payload).unwrap_or(serde_json::Value::Null),
                        status: serde_json::from_str(&status).unwrap_or(TaskStatus::Pending),
                        result: serde_json::from_str(&result).unwrap_or(serde_json::Value::Null),
                        created_at: row.get(6)?,
                        updated_at: row.get(7)?,
                    })
                }).map_err(db_err)?;
                rows.next().transpose().map_err(db_err)?
                    .ok_or_else(|| nm_core::NmError::Internal(format!("task {} not found", task_id)))
            })
            .await
            .map_err(tokio_err)?;
        Ok(task)
    }

    /// 列出节点任务，可指定状态。
    pub async fn list_tasks(
        &self,
        node_id: &NodeId,
        status: Option<TaskStatus>,
    ) -> nm_core::Result<Vec<TaskInfo>> {
        let node_id = node_id.clone();
        let tasks = self
            .conn
            .call(move |conn| {
                let (sql, params) = match status {
                    Some(s) => (
                        "SELECT id, node_id, kind, payload, status, result, created_at, updated_at
                         FROM tasks WHERE node_id = ?1 AND status = ?2
                         ORDER BY created_at ASC",
                        params![node_id, serde_json::to_string(&s).unwrap_or_default()],
                    ),
                    None => (
                        "SELECT id, node_id, kind, payload, status, result, created_at, updated_at
                         FROM tasks WHERE node_id = ?1
                         ORDER BY created_at ASC",
                        params![node_id],
                    ),
                };
                let mut stmt = conn.prepare(sql).map_err(db_err)?;
                let rows = stmt.query_map(params, |row| {
                    let status: String = row.get(4)?;
                    let payload: String = row.get(3)?;
                    let result: String = row.get(5)?;
                    Ok(TaskInfo {
                        id: row.get(0)?,
                        node_id: row.get(1)?,
                        kind: row.get(2)?,
                        payload: serde_json::from_str(&payload).unwrap_or(serde_json::Value::Null),
                        status: serde_json::from_str(&status).unwrap_or(TaskStatus::Pending),
                        result: serde_json::from_str(&result).unwrap_or(serde_json::Value::Null),
                        created_at: row.get(6)?,
                        updated_at: row.get(7)?,
                    })
                }).map_err(db_err)?;
                rows.collect::<Result<_, _>>().map_err(db_err)
            })
            .await
            .map_err(tokio_err)?;
        Ok(tasks)
    }

    /// 回执任务：更新状态与结果。
    pub async fn ack_task(
        &self,
        task_id: &str,
        status: TaskStatus,
        result: &serde_json::Value,
    ) -> nm_core::Result<TaskInfo> {
        let task_id_update = task_id.to_string();
        let task_id_query = task_id.to_string();
        let result_str = serde_json::to_string(result).unwrap_or_default();
        let status_str = serde_json::to_string(&status).unwrap_or_default();
        let now = Utc::now().to_rfc3339();
        self.conn
            .call(move |conn| {
                conn.execute(
                    "UPDATE tasks SET status = ?1, result = ?2, updated_at = ?3 WHERE id = ?4",
                    params![status_str, result_str, now, task_id_update],
                )
                .map_err(db_err)?;
                Ok(())
            })
            .await
            .map_err(tokio_err)?;
        self.get_task(&task_id_query).await
    }
}
