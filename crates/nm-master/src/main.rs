//! nm-master: Master 节点入口。
//!
//! Master 负责维护节点注册表、接收心跳、管理同步数据、管理注册令牌。
//! 数据持久化到 SQLite（默认 `./node-manager.db`）。

mod db;

use chrono::Utc;
use db::Db;
use nm_api::routes as api_routes;
use nm_api::{
    AckTaskRequest, AckTaskResponse, CreateTaskRequest, CreateTaskResponse, HeartbeatRequest,
    HeartbeatResponse, NodeDetailResponse, NodeListResponse, RegisterNodeRequest,
    RegisterNodeResponse, SyncDataRequest, SyncDataResponse, TaskListResponse, API_VERSION,
};
use nm_core::{NodeId, NodeInfo, NodeStatus, NmError};
use salvo::prelude::*;
use serde_json::json;
use std::sync::OnceLock;
use std::time::Duration;
use tokio::time::interval;
use tracing::{error, info};
use uuid::Uuid;

static DB: OnceLock<Db> = OnceLock::new();

fn db() -> &'static Db {
    DB.get().expect("database not initialized")
}

/// 统一 JSON 错误响应。
fn json_error(res: &mut Response, status: StatusCode, message: impl Into<String>) {
    res.status_code(status);
    res.render(Json(json!({ "error": message.into() })));
}

/// 从请求头读取 Bearer Token。
fn bearer_token(req: &Request) -> Option<String> {
    req.headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(|s| s.trim().to_string())
}

#[handler]
async fn create_token(res: &mut Response) {
    let token = Uuid::new_v4().to_string();
    match db().create_token(&token).await {
        Ok(_) => {
            info!("token created: {}", token);
            res.status_code(StatusCode::CREATED);
            res.render(Json(json!({ "token": token })));
        }
        Err(e) => {
            json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
    }
}

#[handler]
async fn revoke_token(req: &mut Request, res: &mut Response) {
    let token = req.param::<String>("token").unwrap_or_default();
    match db().delete_token(&token).await {
        Ok(true) => {
            info!("token revoked: {}", token);
            res.render(Json(json!({ "revoked": true })));
        }
        Ok(false) => {
            json_error(res, StatusCode::NOT_FOUND, "token not found");
        }
        Err(e) => {
            json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
    }
}

#[handler]
async fn register_node(req: &mut Request, res: &mut Response) {
    // 1. 校验 token
    let token = match bearer_token(req) {
        Some(t) => t,
        None => {
            json_error(res, StatusCode::UNAUTHORIZED, "missing authorization token");
            return;
        }
    };

    if !db().token_exists(&token).await.unwrap_or(false) {
        json_error(res, StatusCode::UNAUTHORIZED, "invalid token");
        return;
    }

    // 2. 解析请求体
    let body = match req.parse_json::<RegisterNodeRequest>().await {
        Ok(b) => b,
        Err(e) => {
            json_error(res, StatusCode::BAD_REQUEST, format!("invalid request: {e}"));
            return;
        }
    };

    // 3. 注册节点
    let node = NodeInfo::new(body.name.clone(), body.address);
    let id = node.id.clone();

    match db().create_node(&node).await {
        Ok(_) => {
            info!("node registered: {} ({}) with token {}", id, body.name, token);
            res.status_code(StatusCode::CREATED);
            res.render(Json(RegisterNodeResponse {
                id,
                token,
            }));
        }
        Err(nm_core::NmError::NodeAlreadyExists(_)) => {
            json_error(
                res,
                StatusCode::CONFLICT,
                format!("node {} already registered", body.name),
            );
        }
        Err(e) => {
            json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
    }
}

#[handler]
async fn list_nodes(res: &mut Response) {
    match db().list_nodes().await {
        Ok(nodes) => res.render(Json(NodeListResponse { nodes })),
        Err(e) => json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[handler]
async fn get_node(req: &mut Request, res: &mut Response) {
    let id = req.param::<NodeId>("id").unwrap_or_default();
    match db().get_node(&id).await {
        Ok(Some(node)) => {
            let data = db().get_node_data(&id).await.unwrap_or_default();
            res.render(Json(NodeDetailResponse { node, data }));
        }
        Ok(None) => {
            json_error(res, StatusCode::NOT_FOUND, NmError::NodeNotFound(id).to_string());
        }
        Err(e) => {
            json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
    }
}

#[handler]
async fn delete_node(req: &mut Request, res: &mut Response) {
    let id = req.param::<NodeId>("id").unwrap_or_default();
    match db().delete_node(&id).await {
        Ok(true) => {
            info!("node deleted: {}", id);
            res.render(Json(json!({ "deleted": true })));
        }
        Ok(false) => {
            json_error(res, StatusCode::NOT_FOUND, NmError::NodeNotFound(id).to_string());
        }
        Err(e) => {
            json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
    }
}

#[handler]
async fn heartbeat(req: &mut Request, res: &mut Response) {
    let id = req.param::<NodeId>("id").unwrap_or_default();
    let body = match req.parse_json::<HeartbeatRequest>().await {
        Ok(b) => b,
        Err(e) => {
            json_error(res, StatusCode::BAD_REQUEST, format!("invalid request: {e}"));
            return;
        }
    };

    match db().get_node(&id).await {
        Ok(Some(_)) => {
            let metadata = json!({
                "system": body.system,
                "extra": body.metadata,
            });
            match db().update_heartbeat(&id, body.status, metadata).await {
                Ok(_) => res.render(Json(HeartbeatResponse { accepted: true })),
                Err(e) => json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
            }
        }
        Ok(None) => {
            json_error(res, StatusCode::NOT_FOUND, NmError::NodeNotFound(id).to_string());
        }
        Err(e) => {
            json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
    }
}

#[handler]
async fn get_node_data(req: &mut Request, res: &mut Response) {
    let id = req.param::<NodeId>("id").unwrap_or_default();
    match db().get_node_data(&id).await {
        Ok(data) => res.render(Json(data)),
        Err(e) => json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[handler]
async fn sync_data(req: &mut Request, res: &mut Response) {
    let id = req.param::<NodeId>("id").unwrap_or_default();
    let body = match req.parse_json::<SyncDataRequest>().await {
        Ok(b) => b,
        Err(e) => {
            json_error(res, StatusCode::BAD_REQUEST, format!("invalid request: {e}"));
            return;
        }
    };

    match db().get_node(&id).await {
        Ok(Some(_)) => match db().sync_node_data(&id, body.items).await {
            Ok(count) => res.render(Json(SyncDataResponse { synced: count })),
            Err(e) => json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        },
        Ok(None) => {
            json_error(res, StatusCode::NOT_FOUND, NmError::NodeNotFound(id).to_string());
        }
        Err(e) => {
            json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
    }
}

#[handler]
async fn create_task(req: &mut Request, res: &mut Response) {
    let id = req.param::<NodeId>("id").unwrap_or_default();
    let body = match req.parse_json::<CreateTaskRequest>().await {
        Ok(b) => b,
        Err(e) => {
            json_error(res, StatusCode::BAD_REQUEST, format!("invalid request: {e}"));
            return;
        }
    };

    match db().get_node(&id).await {
        Ok(Some(_)) => match db().create_task(&id, &body.kind, &body.payload).await {
            Ok(task) => {
                info!("task created: {} for node {}", task.id, id);
                res.status_code(StatusCode::CREATED);
                res.render(Json(CreateTaskResponse { task }));
            }
            Err(e) => json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        },
        Ok(None) => {
            json_error(res, StatusCode::NOT_FOUND, NmError::NodeNotFound(id).to_string());
        }
        Err(e) => {
            json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
    }
}

#[handler]
async fn list_tasks(req: &mut Request, res: &mut Response) {
    let id = req.param::<NodeId>("id").unwrap_or_default();

    match db().get_node(&id).await {
        Ok(Some(_)) => {
            let status = req.query::<String>("status")
                .and_then(|s| serde_json::from_str(&s).ok());
            match db().list_tasks(&id, status).await {
                Ok(tasks) => res.render(Json(TaskListResponse { tasks })),
                Err(e) => json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
            }
        }
        Ok(None) => {
            json_error(res, StatusCode::NOT_FOUND, NmError::NodeNotFound(id).to_string());
        }
        Err(e) => {
            json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
    }
}

#[handler]
async fn ack_task(req: &mut Request, res: &mut Response) {
    let id = req.param::<NodeId>("id").unwrap_or_default();
    let task_id = req.param::<String>("task_id").unwrap_or_default();
    let body = match req.parse_json::<AckTaskRequest>().await {
        Ok(b) => b,
        Err(e) => {
            json_error(res, StatusCode::BAD_REQUEST, format!("invalid request: {e}"));
            return;
        }
    };

    match db().get_node(&id).await {
        Ok(Some(_)) => match db().ack_task(&task_id, body.status, &body.result).await {
            Ok(task) => res.render(Json(AckTaskResponse { task })),
            Err(e) => json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        },
        Ok(None) => {
            json_error(res, StatusCode::NOT_FOUND, NmError::NodeNotFound(id).to_string());
        }
        Err(e) => {
            json_error(res, StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
    }
}

/// 后台任务：定期检查节点心跳，超时的节点标记为 Offline。
async fn heartbeat_monitor(offline_timeout: Duration, check_interval: Duration) {
    let mut ticker = interval(check_interval);
    loop {
        ticker.tick().await;

        let nodes = match db().list_nodes().await {
            Ok(nodes) => nodes,
            Err(e) => {
                error!("failed to list nodes for offline check: {}", e);
                continue;
            }
        };

        let now = Utc::now();
        for node in nodes {
            if node.status != NodeStatus::Online {
                continue;
            }
            let elapsed_secs = now.signed_duration_since(node.last_heartbeat).num_seconds();
            if elapsed_secs > offline_timeout.as_secs() as i64 {
                match db().update_node_status(&node.id, NodeStatus::Offline).await {
                    Ok(_) => {
                        info!(
                            "node {} marked offline (last heartbeat {}s ago)",
                            node.id, elapsed_secs
                        );
                    }
                    Err(e) => {
                        error!("failed to mark node {} offline: {}", node.id, e);
                    }
                }
            }
        }
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt().init();

    let db_path = std::env::var("NM_DB_PATH").unwrap_or_else(|_| "node-manager.db".to_string());
    let db = Db::open(&db_path).await.expect("failed to open database");
    let _ = DB.set(db);

    let offline_timeout = std::env::var("NM_OFFLINE_TIMEOUT_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .map(Duration::from_secs)
        .unwrap_or(Duration::from_secs(30));
    let check_interval = std::env::var("NM_OFFLINE_CHECK_INTERVAL_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .map(Duration::from_secs)
        .unwrap_or(Duration::from_secs(10));

    tokio::spawn(heartbeat_monitor(offline_timeout, check_interval));

    let router = Router::with_path(API_VERSION)
        .push(
            Router::with_path("/tokens")
                .post(create_token)
                .push(Router::with_path("{token}").delete(revoke_token)),
        )
        .push(
            Router::with_path(api_routes::NODES)
                .post(register_node)
                .get(list_nodes)
                .push(
                    Router::with_path("{id}")
                        .get(get_node)
                        .delete(delete_node)
                        .push(Router::with_path(api_routes::HEARTBEAT).post(heartbeat))
                        .push(Router::with_path(api_routes::DATA).post(sync_data).get(get_node_data))
                        .push(
                            Router::with_path(api_routes::TASKS)
                                .post(create_task)
                                .get(list_tasks)
                                .push(Router::with_path("{task_id}/ack").post(ack_task)),
                        ),
                ),
        );

    info!("master listening on 0.0.0.0:5800, db: {}", db_path);
    let acceptor = TcpListener::new("0.0.0.0:5800").bind().await;
    Server::new(acceptor).serve(router).await;
}
