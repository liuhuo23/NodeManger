//! Worker 本地 SQLite 缓存。
//!
//! 用于持久化保存：注册信息、收到的任务、从 Master 拉取的数据。

use chrono::Utc;
use nm_api::TaskInfo;
use rusqlite::params;
use std::path::Path;
use tokio_rusqlite::Connection;

/// 本地数据库连接包装。
#[derive(Clone)]
pub struct LocalDb {
    conn: Connection,
}

fn db_err(e: impl std::fmt::Display) -> anyhow::Error {
    anyhow::anyhow!("{}", e)
}

fn tokio_err(e: tokio_rusqlite::Error<anyhow::Error>) -> anyhow::Error {
    match e {
        tokio_rusqlite::Error::Error(err) => err,
        tokio_rusqlite::Error::ConnectionClosed => {
            anyhow::anyhow!("database connection closed")
        }
        _ => anyhow::anyhow!("database operation failed"),
    }
}

impl LocalDb {
    /// 打开本地数据库，默认路径 `./node-worker.db`。
    pub async fn open<P: AsRef<Path>>(path: P) -> anyhow::Result<Self> {
        let conn = Connection::open(path).await.map_err(db_err)?;
        conn.call(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS registration (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    node_id TEXT NOT NULL,
                    master TEXT NOT NULL,
                    token TEXT NOT NULL,
                    registered_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS tasks (
                    id TEXT PRIMARY KEY,
                    node_id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    status TEXT NOT NULL,
                    result TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS cache (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );"
            )
            .map_err(db_err)
        })
        .await
        .map_err(tokio_err)?;
        Ok(Self { conn })
    }

    /// 保存注册信息。
    pub async fn save_registration(
        &self,
        node_id: &str,
        master: &str,
        token: &str,
    ) -> anyhow::Result<()> {
        let node_id = node_id.to_string();
        let master = master.to_string();
        let token = token.to_string();
        let now = Utc::now().to_rfc3339();
        self.conn
            .call(move |conn| {
                conn.execute(
                    "INSERT INTO registration (id, node_id, master, token, registered_at)
                     VALUES (1, ?1, ?2, ?3, ?4)
                     ON CONFLICT(id) DO UPDATE SET
                         node_id = excluded.node_id,
                         master = excluded.master,
                         token = excluded.token,
                         registered_at = excluded.registered_at",
                    params![node_id, master, token, now],
                )
                .map_err(db_err)?;
                Ok(())
            })
            .await
            .map_err(tokio_err)?;
        Ok(())
    }

    /// 加载注册信息。
    #[allow(dead_code)]
    pub async fn load_registration(&self) -> anyhow::Result<Option<Registration>> {
        let reg = self
            .conn
            .call(|conn| {
                let mut stmt = conn
                    .prepare("SELECT node_id, master, token, registered_at FROM registration WHERE id = 1")
                    .map_err(db_err)?;
                let mut rows = stmt.query_map([], |row| {
                    Ok(Registration {
                        node_id: row.get(0)?,
                        master: row.get(1)?,
                        token: row.get(2)?,
                        registered_at: row.get(3)?,
                    })
                }).map_err(db_err)?;
                rows.next().transpose().map_err(db_err)
            })
            .await
            .map_err(tokio_err)?;
        Ok(reg)
    }

    /// 保存任务到本地缓存。
    pub async fn save_task(&self, task: &TaskInfo) -> anyhow::Result<()> {
        let task = task.clone();
        let payload = serde_json::to_string(&task.payload).unwrap_or_default();
        let result = serde_json::to_string(&task.result).unwrap_or_default();
        let status = serde_json::to_string(&task.status).unwrap_or_default();
        self.conn
            .call(move |conn| {
                conn.execute(
                    "INSERT INTO tasks (id, node_id, kind, payload, status, result, created_at, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                     ON CONFLICT(id) DO UPDATE SET
                         status = excluded.status,
                         result = excluded.result,
                         updated_at = excluded.updated_at",
                    params![
                        task.id,
                        task.node_id,
                        task.kind,
                        payload,
                        status,
                        result,
                        task.created_at,
                        task.updated_at
                    ],
                )
                .map_err(db_err)?;
                Ok(())
            })
            .await
            .map_err(tokio_err)?;
        Ok(())
    }

    /// 更新本地任务状态。
    pub async fn update_task_status(
        &self,
        task_id: &str,
        status: &str,
        result: &serde_json::Value,
    ) -> anyhow::Result<()> {
        let task_id = task_id.to_string();
        let status = status.to_string();
        let result = serde_json::to_string(result).unwrap_or_default();
        let now = Utc::now().to_rfc3339();
        self.conn
            .call(move |conn| {
                conn.execute(
                    "UPDATE tasks SET status = ?1, result = ?2, updated_at = ?3 WHERE id = ?4",
                    params![status, result, now, task_id],
                )
                .map_err(db_err)?;
                Ok(())
            })
            .await
            .map_err(tokio_err)?;
        Ok(())
    }

    /// 列出本地缓存的任务。
    #[allow(dead_code)]
    pub async fn list_tasks(&self) -> anyhow::Result<Vec<TaskInfo>> {
        let tasks = self
            .conn
            .call(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, node_id, kind, payload, status, result, created_at, updated_at
                     FROM tasks ORDER BY created_at DESC"
                ).map_err(db_err)?;
                let rows = stmt.query_map([], |row| {
                    let payload: String = row.get(3)?;
                    let result: String = row.get(5)?;
                    let status: String = row.get(4)?;
                    Ok(TaskInfo {
                        id: row.get(0)?,
                        node_id: row.get(1)?,
                        kind: row.get(2)?,
                        payload: serde_json::from_str(&payload).unwrap_or(serde_json::Value::Null),
                        status: serde_json::from_str(&status).unwrap_or_default(),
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

    /// 设置缓存数据。
    pub async fn set_cache(
        &self,
        key: &str,
        value: &serde_json::Value,
    ) -> anyhow::Result<()> {
        let key = key.to_string();
        let value = serde_json::to_string(value).unwrap_or_default();
        let now = Utc::now().to_rfc3339();
        self.conn
            .call(move |conn| {
                conn.execute(
                    "INSERT INTO cache (key, value, updated_at)
                     VALUES (?1, ?2, ?3)
                     ON CONFLICT(key) DO UPDATE SET
                         value = excluded.value,
                         updated_at = excluded.updated_at",
                    params![key, value, now],
                )
                .map_err(db_err)?;
                Ok(())
            })
            .await
            .map_err(tokio_err)?;
        Ok(())
    }

    /// 获取缓存数据。
    #[allow(dead_code)]
    pub async fn get_cache(&self, key: &str) -> anyhow::Result<Option<serde_json::Value>> {
        let key = key.to_string();
        let value = self
            .conn
            .call(move |conn| {
                let mut stmt = conn.prepare("SELECT value FROM cache WHERE key = ?1").map_err(db_err)?;
                let mut rows = stmt.query_map(params![key], |row| {
                    let v: String = row.get(0)?;
                    Ok(v)
                }).map_err(db_err)?;
                rows.next().transpose().map_err(db_err)
            })
            .await
            .map_err(tokio_err)?;
        Ok(value.and_then(|v| serde_json::from_str(&v).ok()))
    }

    /// 获取所有缓存数据。
    #[allow(dead_code)]
    pub async fn get_all_cache(&self) -> anyhow::Result<std::collections::HashMap<String, serde_json::Value>> {
        let items = self
            .conn
            .call(|conn| {
                let mut stmt = conn.prepare("SELECT key, value FROM cache").map_err(db_err)?;
                let rows = stmt.query_map([], |row| {
                    let key: String = row.get(0)?;
                    let value: String = row.get(1)?;
                    Ok((key, value))
                }).map_err(db_err)?;
                rows.collect::<Result<Vec<_>, _>>().map_err(db_err)
            })
            .await
            .map_err(tokio_err)?;
        let mut map = std::collections::HashMap::new();
        for (key, value) in items {
            if let Ok(v) = serde_json::from_str(&value) {
                map.insert(key, v);
            }
        }
        Ok(map)
    }
}

/// 注册信息。
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct Registration {
    pub node_id: String,
    pub master: String,
    pub token: String,
    pub registered_at: String,
}
