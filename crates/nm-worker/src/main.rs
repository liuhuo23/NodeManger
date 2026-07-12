//! nm-worker: Worker 节点入口。
//!
//! Worker 启动后向 Master 注册，随后周期性地发送心跳，并拉取/执行 Master 下发的任务。
//! 同时维护本地 SQLite 缓存：注册信息、任务、从 Master 拉取的数据。

mod db;

use clap::Parser;
use db::LocalDb;
use nm_api::routes as api_routes;
use nm_api::{
    AckTaskRequest, HeartbeatRequest, RegisterNodeRequest, TaskStatus, API_VERSION,
};
use nm_core::NodeStatus;
use reqwest::Client;
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info};

#[derive(Parser)]
#[command(name = "nm-worker")]
#[command(about = "Node manager worker agent")]
struct Args {
    /// Master 地址，例如 http://127.0.0.1:5800
    #[arg(short, long, default_value = "http://127.0.0.1:5800")]
    master: String,

    /// 注册令牌（从 Master 创建或管理员提供）。
    #[arg(short, long)]
    token: String,

    /// 当前 Worker 节点名称。
    #[arg(short, long, default_value = "worker-1")]
    name: String,

    /// 当前 Worker 节点监听地址（目前用于注册信息）。
    #[arg(short, long, default_value = "127.0.0.1:0")]
    address: String,

    /// 任务/数据拉取间隔（秒）。
    #[arg(long, default_value = "10")]
    sync_interval: u64,

    /// 本地数据库路径。
    #[arg(long, default_value = "node-worker.db")]
    db_path: String,
}

async fn heartbeat_loop(master: Arc<String>, node_id: Arc<String>, client: Client) {
    let heartbeat_url = format!(
        "{}{}{}/{}/{}",
        master, API_VERSION, api_routes::NODES, node_id, api_routes::HEARTBEAT
    );
    let mut interval = tokio::time::interval(Duration::from_secs(5));

    loop {
        interval.tick().await;
        let payload = HeartbeatRequest {
            status: NodeStatus::Online,
            system: nm_core::SystemInfo::collect(),
            metadata: serde_json::json!({}),
        };

        match client.post(&heartbeat_url).json(&payload).send().await {
            Ok(resp) => {
                if resp.status().is_success() {
                    info!("heartbeat ok");
                } else {
                    error!("heartbeat failed: {}", resp.status());
                }
            }
            Err(e) => {
                error!("heartbeat request error: {}", e);
            }
        }
    }
}

async fn sync_loop(
    master: Arc<String>,
    node_id: Arc<String>,
    client: Client,
    local_db: LocalDb,
    interval_secs: u64,
) {
    let list_url = format!(
        "{}{}{}/{}{}?status=pending",
        master, API_VERSION, api_routes::NODES, node_id, api_routes::TASKS
    );
    let data_url = format!(
        "{}{}{}/{}{}",
        master, API_VERSION, api_routes::NODES, node_id, api_routes::DATA
    );
    let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));

    loop {
        interval.tick().await;

        // 1. 拉取任务
        let tasks = match client.get(&list_url).send().await {
            Ok(resp) => {
                if resp.status().is_success() {
                    match resp.json::<nm_api::TaskListResponse>().await {
                        Ok(body) => body.tasks,
                        Err(e) => {
                            error!("failed to parse task list: {}", e);
                            continue;
                        }
                    }
                } else {
                    error!("list tasks failed: {}", resp.status());
                    continue;
                }
            }
            Err(e) => {
                error!("list tasks request error: {}", e);
                continue;
            }
        };

        for task in tasks {
            if let Err(e) = local_db.save_task(&task).await {
                error!("failed to cache task {}: {}", task.id, e);
            }

            info!(
                "executing task {}: kind={}",
                task.id, task.kind
            );

            // 简单执行：根据 kind 打印日志，后续可扩展为真正的本地操作。
            let result = match task.kind.as_str() {
                "echo" => {
                    info!("echo task payload: {:?}", task.payload);
                    serde_json::json!({ "ok": true })
                }
                "config" => {
                    info!("applying config: {:?}", task.payload);
                    serde_json::json!({ "ok": true, "applied": true })
                }
                _ => {
                    info!("unknown task kind, treating as no-op");
                    serde_json::json!({ "ok": true, "noop": true })
                }
            };

            // 更新本地任务状态为 running
            if let Err(e) = local_db
                .update_task_status(&task.id,
                    &serde_json::to_string(&TaskStatus::Running).unwrap_or_default(),
                    &result
                )
                .await
            {
                error!("failed to update task {} status: {}", task.id, e);
            }

            let ack_url = format!(
                "{}{}{}/{}{}/{}/ack",
                master, API_VERSION, api_routes::NODES, node_id, api_routes::TASKS, task.id
            );
            let ack = AckTaskRequest {
                status: TaskStatus::Completed,
                result: result.clone(),
            };
            match client.post(&ack_url).json(&ack).send().await {
                Ok(resp) => {
                    if resp.status().is_success() {
                        info!("task {} ack completed", task.id);
                    } else {
                        error!("task {} ack failed: {}", task.id, resp.status());
                    }
                }
                Err(e) => {
                    error!("task {} ack request error: {}", task.id, e);
                }
            }

            // 本地回执后也标记为 completed
            if let Err(e) = local_db
                .update_task_status(
                    &task.id,
                    &serde_json::to_string(&TaskStatus::Completed).unwrap_or_default(),
                    &result
                )
                .await
            {
                error!("failed to update task {} status: {}", task.id, e);
            }
        }

        // 2. 拉取并缓存 Master 数据
        match client.get(&data_url).send().await {
            Ok(resp) => {
                if resp.status().is_success() {
                    match resp.json::<nm_core::NodeData>().await {
                        Ok(data) => {
                            if let Err(e) = local_db.set_cache("master_data", &serde_json::to_value(&data).unwrap_or_default()).await {
                                error!("failed to cache master data: {}", e);
                            } else {
                                info!("master data cached, {} keys", data.items.len());
                            }
                        }
                        Err(e) => {
                            error!("failed to parse master data: {}", e);
                        }
                    }
                } else {
                    error!("get master data failed: {}", resp.status());
                }
            }
            Err(e) => {
                error!("get master data request error: {}", e);
            }
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().init();

    let args = Args::parse();
    let client = Client::new();
    let local_db = LocalDb::open(&args.db_path).await?;

    let register_url = format!("{}{}{}", args.master, API_VERSION, api_routes::NODES);
    info!("registering worker at {}", register_url);

    let resp = client
        .post(&register_url)
        .header("Authorization", format!("Bearer {}", args.token))
        .json(&RegisterNodeRequest {
            name: args.name.clone(),
            address: args.address,
        })
        .send()
        .await?;

    if !resp.status().is_success() {
        let text = resp.text().await?;
        anyhow::bail!("registration failed: {}", text);
    }

    let body = resp.json::<nm_api::RegisterNodeResponse>().await?;
    let node_id = Arc::new(body.id);
    let master = Arc::new(args.master);
    info!("registered as node {}", node_id);

    // 保存注册信息到本地缓存
    local_db.save_registration(&node_id,
        &master,
        &args.token
    ).await?;

    let heartbeat_handle = tokio::spawn(heartbeat_loop(master.clone(), node_id.clone(), client.clone()));
    let sync_handle = tokio::spawn(sync_loop(
        master.clone(),
        node_id.clone(),
        client.clone(),
        local_db.clone(),
        args.sync_interval,
    ));

    let (hb, sh) = tokio::join!(heartbeat_handle, sync_handle);
    hb?;
    sh?;

    Ok(())
}
