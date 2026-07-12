//! nm-cli: Node Manager 命令行工具。
//!
//! 提供以下能力：
//! - `master add`: 向 Master 注册当前机器为一个 Worker 节点。
//! - `node list`:  查看已注册节点列表。
//! - `node delete`: 删除一个或多个节点。
//! - `token create`: 在 Master 上创建一个新的注册令牌。
//! - `token revoke`: 吊销注册令牌。
//! - `local status/tasks/cache`: 查看 Worker 本地缓存（需在 Worker 机器上执行）。

use clap::{Parser, Subcommand};
use nm_api::routes as api_routes;
use nm_api::{
    CreateTaskRequest, HeartbeatRequest, RegisterNodeRequest, TaskStatus, API_VERSION,
};
use nm_core::{NodeStatus, SystemInfo};
use reqwest::Client;
use tracing::{error, info};

#[derive(Parser)]
#[command(name = "nm-cli")]
#[command(about = "Node Manager CLI")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// 添加/注册 Master 并自动注册本机为 Worker 节点。
    Master {
        #[command(subcommand)]
        action: MasterAction,
    },
    /// 节点管理。
    Node {
        #[command(subcommand)]
        action: NodeAction,
    },
    /// 令牌管理。
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },
    /// 任务管理。
    Task {
        #[command(subcommand)]
        action: TaskAction,
    },
    /// 查看 Worker 本地缓存（需在 Worker 机器上执行）。
    Local {
        #[command(subcommand)]
        action: LocalAction,
    },
}

#[derive(Subcommand)]
enum MasterAction {
    /// 使用 Master API 和 Token 自动注册当前机器。
    Add {
        /// Master API 地址，例如 http://127.0.0.1:5800
        #[arg(short, long)]
        api: String,

        /// 注册令牌。
        #[arg(short, long)]
        token: String,

        /// 节点名称，默认使用本机 hostname。
        #[arg(short, long)]
        name: Option<String>,

        /// 节点地址，默认使用本机本地 IP 和默认端口。
        #[arg(long, default_value = "127.0.0.1:0")]
        address: String,
    },
}

#[derive(Subcommand)]
enum NodeAction {
    /// 列出所有节点。
    List {
        /// Master API 地址。
        #[arg(short, long)]
        api: String,
    },
    /// 删除一个或多个节点。
    Delete {
        /// Master API 地址。
        #[arg(short, long)]
        api: String,

        /// 节点 ID，可重复指定多个。
        #[arg(short, long, action = clap::ArgAction::Append)]
        id: Vec<String>,
    },
    /// 向 Master 发送一次心跳（携带系统信息）。
    Heartbeat {
        /// Master API 地址。
        #[arg(short, long)]
        api: String,

        /// 节点 ID。
        #[arg(short, long)]
        id: String,
    },
}

#[derive(Subcommand)]
enum TokenAction {
    /// 在 Master 上创建新的注册令牌。
    Create {
        /// Master API 地址。
        #[arg(short, long)]
        api: String,
    },
    /// 吊销/删除注册令牌。
    Revoke {
        /// Master API 地址。
        #[arg(short, long)]
        api: String,

        /// 要吊销的令牌。
        #[arg(short, long)]
        token: String,
    },
}

#[derive(Subcommand)]
enum TaskAction {
    /// 为指定节点创建任务。
    Create {
        /// Master API 地址。
        #[arg(short, long)]
        api: String,

        /// 节点 ID。
        #[arg(short, long)]
        node_id: String,

        /// 任务类型，例如 echo、config。
        #[arg(short, long)]
        kind: String,

        /// 任务 payload（JSON 字符串）。
        #[arg(short, long, default_value = "{}")]
        payload: String,
    },
    /// 列出节点任务。
    List {
        /// Master API 地址。
        #[arg(short, long)]
        api: String,

        /// 节点 ID。
        #[arg(short, long)]
        node_id: String,

        /// 按状态过滤，例如 pending、completed、failed。
        #[arg(short, long)]
        status: Option<String>,
    },
    /// 手动回执任务。
    Ack {
        /// Master API 地址。
        #[arg(short, long)]
        api: String,

        /// 节点 ID。
        #[arg(short, long)]
        node_id: String,

        /// 任务 ID。
        #[arg(short, long)]
        task_id: String,

        /// 回执状态：completed 或 failed。
        #[arg(short, long, default_value = "completed")]
        status: String,

        /// 回执结果（JSON 字符串）。
        #[arg(short, long, default_value = "{}")]
        result: String,
    },
}

#[derive(Subcommand)]
enum LocalAction {
    /// 查看 Worker 注册信息。
    Status {
        /// Worker 本地数据库路径。
        #[arg(short, long, default_value = "node-worker.db")]
        db_path: String,
    },
    /// 查看 Worker 本地缓存的任务。
    Tasks {
        /// Worker 本地数据库路径。
        #[arg(short, long, default_value = "node-worker.db")]
        db_path: String,
    },
    /// 查看 Worker 本地缓存的 Master 数据。
    Cache {
        /// Worker 本地数据库路径。
        #[arg(short, long, default_value = "node-worker.db")]
        db_path: String,

        /// 指定 key，默认显示全部。
        #[arg(short, long)]
        key: Option<String>,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter("info")
        .init();

    let cli = Cli::parse();
    let client = Client::new();

    match cli.command {
        Commands::Master { action: MasterAction::Add { api, token, name, address } } => {
            let name = name.unwrap_or_else(|| {
                SystemInfo::collect().hostname
            });

            let url = format!("{}{}{}", api, API_VERSION, api_routes::NODES);
            info!("registering node {} to {}", name, url);

            let resp = client
                .post(&url)
                .header("Authorization", format!("Bearer {}", token))
                .json(&RegisterNodeRequest { name, address })
                .send()
                .await?;

            if !resp.status().is_success() {
                let text = resp.text().await?;
                anyhow::bail!("registration failed: {}", text);
            }

            let body = resp.json::<nm_api::RegisterNodeResponse>().await?;
            info!("node registered successfully: id={}", body.id);
            println!("{}", body.id);
        }

        Commands::Node { action: NodeAction::List { api } } => {
            let url = format!("{}{}{}", api, API_VERSION, api_routes::NODES);
            let resp = client.get(&url).send().await?;
            if !resp.status().is_success() {
                anyhow::bail!("list nodes failed: {}", resp.text().await?);
            }
            let body = resp.json::<nm_api::NodeListResponse>().await?;
            println!("{}", serde_json::to_string_pretty(&body)?);
        }

        Commands::Node { action: NodeAction::Delete { api, id } } => {
            for node_id in &id {
                let url = format!("{}{}{}/{}", api, API_VERSION, api_routes::NODES, node_id);
                let resp = client.delete(&url).send().await?;
                if !resp.status().is_success() {
                    error!("delete node {} failed: {}", node_id, resp.status());
                } else {
                    info!("node {} deleted", node_id);
                }
            }
        }

        Commands::Node { action: NodeAction::Heartbeat { api, id } } => {
            let url = format!(
                "{}{}{}/{}/{}",
                api, API_VERSION, api_routes::NODES, id, api_routes::HEARTBEAT
            );
            let payload = HeartbeatRequest {
                status: NodeStatus::Online,
                system: SystemInfo::collect(),
                metadata: serde_json::Value::Null,
            };
            let resp = client.post(&url).json(&payload).send().await?;
            if !resp.status().is_success() {
                anyhow::bail!("heartbeat failed: {}", resp.text().await?);
            }
            info!("heartbeat sent to {}", id);
        }

        Commands::Token { action: TokenAction::Create { api } } => {
            let url = format!("{}{}/tokens", api, API_VERSION);
            let resp = client.post(&url).send().await?;
            if !resp.status().is_success() {
                anyhow::bail!("create token failed: {}", resp.text().await?);
            }
            let body = resp.json::<serde_json::Value>().await?;
            if let Some(token) = body.get("token").and_then(|v| v.as_str()) {
                info!("token created: {}", token);
                println!("{}", token);
            } else {
                error!("unexpected response: {:?}", body);
            }
        }

        Commands::Token { action: TokenAction::Revoke { api, token } } => {
            let url = format!("{}{}/tokens/{}", api, API_VERSION, token);
            let resp = client.delete(&url).send().await?;
            if !resp.status().is_success() {
                anyhow::bail!("revoke token failed: {}", resp.text().await?);
            }
            info!("token revoked");
        }

        Commands::Task { action: TaskAction::Create { api, node_id, kind, payload } } => {
            let payload_json = serde_json::from_str(&payload).unwrap_or(serde_json::Value::String(payload));
            let url = format!(
                "{}{}{}/{}{}",
                api, API_VERSION, api_routes::NODES, node_id, api_routes::TASKS
            );
            let resp = client
                .post(&url)
                .json(&CreateTaskRequest { kind, payload: payload_json })
                .send()
                .await?;
            if !resp.status().is_success() {
                anyhow::bail!("create task failed: {}", resp.text().await?);
            }
            let body = resp.json::<nm_api::CreateTaskResponse>().await?;
            info!("task created: {}", body.task.id);
            println!("{}", body.task.id);
        }

        Commands::Task { action: TaskAction::List { api, node_id, status } } => {
            let mut url = format!(
                "{}{}{}/{}{}",
                api, API_VERSION, api_routes::NODES, node_id, api_routes::TASKS
            );
            if let Some(s) = status {
                url.push_str("?status=");
                url.push_str(&s);
            }
            let resp = client.get(&url).send().await?;
            if !resp.status().is_success() {
                anyhow::bail!("list tasks failed: {}", resp.text().await?);
            }
            let body = resp.json::<nm_api::TaskListResponse>().await?;
            println!("{}", serde_json::to_string_pretty(&body)?);
        }

        Commands::Task { action: TaskAction::Ack { api, node_id, task_id, status, result } } => {
            let status = match status.as_str() {
                "completed" => TaskStatus::Completed,
                "failed" => TaskStatus::Failed,
                "running" => TaskStatus::Running,
                _ => TaskStatus::Completed,
            };
            let result_json = serde_json::from_str(&result).unwrap_or(serde_json::Value::String(result));
            let url = format!(
                "{}{}{}/{}{}/{}/ack",
                api, API_VERSION, api_routes::NODES, node_id, api_routes::TASKS, task_id
            );
            let resp = client
                .post(&url)
                .json(&nm_api::AckTaskRequest { status, result: result_json })
                .send()
                .await?;
            if !resp.status().is_success() {
                anyhow::bail!("ack task failed: {}", resp.text().await?);
            }
            info!("task {} acked", task_id);
        }

        Commands::Local { action: LocalAction::Status { db_path } } => {
            let local_db = nm_worker::db::LocalDb::open(&db_path).await?;
            match local_db.load_registration().await {
                Ok(Some(reg)) => {
                    println!("{}", serde_json::to_string_pretty(&serde_json::json!({
                        "node_id": reg.node_id,
                        "master": reg.master,
                        "token": reg.token,
                        "registered_at": reg.registered_at,
                    }))?);
                }
                Ok(None) => {
                    println!("no registration found in {}", db_path);
                }
                Err(e) => {
                    anyhow::bail!("failed to load registration: {}", e);
                }
            }
        }

        Commands::Local { action: LocalAction::Tasks { db_path } } => {
            let local_db = nm_worker::db::LocalDb::open(&db_path).await?;
            let tasks = local_db.list_tasks().await?;
            println!("{}", serde_json::to_string_pretty(&serde_json::json!({ "tasks": tasks }))?);
        }

        Commands::Local { action: LocalAction::Cache { db_path, key } } => {
            let local_db = nm_worker::db::LocalDb::open(&db_path).await?;
            match key {
                Some(k) => {
                    let value = local_db.get_cache(&k).await?;
                    println!("{}", serde_json::to_string_pretty(&serde_json::json!({ "key": k, "value": value }))?);
                }
                None => {
                    let all = local_db.get_all_cache().await?;
                    println!("{}", serde_json::to_string_pretty(&serde_json::json!({ "cache": all }))?);
                }
            }
        }
    }

    Ok(())
}
