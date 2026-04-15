use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::Arc,
};

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Path, Query, State,
    },
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, RwLock};
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::{error, info, warn};

#[derive(Clone)]
struct AppState {
    inner: Arc<RwLock<RelayState>>,
}

#[derive(Default)]
struct RelayState {
    bundles: HashMap<String, StoredBundle>,
    online: HashMap<String, mpsc::UnboundedSender<ServerWsFrame>>,
    offline_queue: HashMap<String, Vec<QueuedPacket>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredBundle {
    user_id: String,
    bundle_b64: String,
    updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct QueuedPacket {
    from: String,
    to: String,
    kind: PacketKind,
    packet_b64: String,
    queued_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum PacketKind {
    SessionInit,
    SessionAck,
    EncryptedMessage,
    Control,
}

#[derive(Debug, Serialize, Deserialize)]
struct PublishBundleRequest {
    bundle_b64: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct BundleResponse {
    found: bool,
    bundle: Option<StoredBundle>,
}

#[derive(Debug, Serialize, Deserialize)]
struct HealthResponse {
    ok: bool,
    users_with_bundles: usize,
    online_clients: usize,
    queued_packets: usize,
}

#[derive(Debug, Deserialize)]
struct WsQuery {
    user_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ClientWsFrame {
    SendPacket {
        to: String,
        kind: PacketKind,
        packet_b64: String,
    },
    Ping {
        nonce: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ServerWsFrame {
    Connected {
        user_id: String,
        queued_delivered: usize,
    },
    Packet {
        from: String,
        to: String,
        kind: PacketKind,
        packet_b64: String,
        queued: bool,
        queued_at_ms: i64,
    },
    Ack {
        message: String,
    },
    Pong {
        nonce: String,
    },
    Error {
        message: String,
    },
}

#[tokio::main]
async fn main() {
    init_tracing();

    let bind_addr = std::env::var("ASTRA_BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".to_string());
    let state = AppState {
        inner: Arc::new(RwLock::new(RelayState::default())),
    };

    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/bundles/:user_id", post(publish_bundle).get(fetch_bundle))
        .route("/v1/ws", get(ws_handler))
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    let addr: SocketAddr = bind_addr
        .parse()
        .expect("ASTRA_BIND_ADDR must be a valid socket address");

    info!(%addr, "starting astra-relay");

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("failed to bind TCP listener");

    axum::serve(listener, app)
        .await
        .expect("server terminated unexpectedly");
}

async fn healthz(State(state): State<AppState>) -> impl IntoResponse {
    let guard = state.inner.read().await;
    let queued_packets = guard.offline_queue.values().map(Vec::len).sum();
    Json(HealthResponse {
        ok: true,
        users_with_bundles: guard.bundles.len(),
        online_clients: guard.online.len(),
        queued_packets,
    })
}

async fn publish_bundle(
    Path(user_id): Path<String>,
    State(state): State<AppState>,
    Json(payload): Json<PublishBundleRequest>,
) -> Result<impl IntoResponse, (StatusCode, Json<ServerWsFrame>)> {
    ensure_valid_base64(&payload.bundle_b64)?;

    let bundle = StoredBundle {
        user_id: user_id.clone(),
        bundle_b64: payload.bundle_b64,
        updated_at_ms: now_ms(),
    };

    let mut guard = state.inner.write().await;
    guard.bundles.insert(user_id.clone(), bundle.clone());
    info!(%user_id, "bundle published");

    Ok((StatusCode::OK, Json(bundle)))
}

async fn fetch_bundle(
    Path(user_id): Path<String>,
    State(state): State<AppState>,
) -> impl IntoResponse {
    let guard = state.inner.read().await;
    let bundle = guard.bundles.get(&user_id).cloned();
    let status = if bundle.is_some() {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    (
        status,
        Json(BundleResponse {
            found: bundle.is_some(),
            bundle,
        }),
    )
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    Query(query): Query<WsQuery>,
    State(state): State<AppState>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| websocket_session(socket, state, query.user_id))
}

async fn websocket_session(socket: WebSocket, state: AppState, user_id: String) {
    let (mut sender, mut receiver) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<ServerWsFrame>();

    let queued_messages = {
        let mut guard = state.inner.write().await;
        if let Some(existing) = guard.online.insert(user_id.clone(), tx.clone()) {
            let _ = existing.send(ServerWsFrame::Error {
                message: "another connection replaced this session".to_string(),
            });
        }
        guard.offline_queue.remove(&user_id).unwrap_or_default()
    };

    let queued_count = queued_messages.len();
    let _ = tx.send(ServerWsFrame::Connected {
        user_id: user_id.clone(),
        queued_delivered: queued_count,
    });

    for packet in queued_messages {
        let _ = tx.send(ServerWsFrame::Packet {
            from: packet.from,
            to: packet.to,
            kind: packet.kind,
            packet_b64: packet.packet_b64,
            queued: true,
            queued_at_ms: packet.queued_at_ms,
        });
    }

    let send_task = tokio::spawn(async move {
        while let Some(frame) = rx.recv().await {
            match serde_json::to_string(&frame) {
                Ok(text) => {
                    if sender.send(Message::Text(text)).await.is_err() {
                        break;
                    }
                }
                Err(err) => {
                    error!(error = %err, "failed to serialize server frame");
                    break;
                }
            }
        }
    });

    while let Some(result) = receiver.next().await {
        match result {
            Ok(Message::Text(text)) => {
                if let Err(err) = handle_client_frame(&state, &user_id, &tx, &text).await {
                    let _ = tx.send(ServerWsFrame::Error { message: err });
                }
            }
            Ok(Message::Binary(bytes)) => {
                let as_text = match String::from_utf8(bytes.to_vec()) {
                    Ok(value) => value,
                    Err(_) => {
                        let _ = tx.send(ServerWsFrame::Error {
                            message: "binary frames must contain UTF-8 JSON".to_string(),
                        });
                        continue;
                    }
                };
                if let Err(err) = handle_client_frame(&state, &user_id, &tx, &as_text).await {
                    let _ = tx.send(ServerWsFrame::Error { message: err });
                }
            }
            Ok(Message::Ping(payload)) => {
                let nonce = String::from_utf8_lossy(&payload).to_string();
                let _ = tx.send(ServerWsFrame::Pong { nonce });
            }
            Ok(Message::Pong(_)) => {}
            Ok(Message::Close(_)) => break,
            Err(err) => {
                warn!(user_id = %user_id, error = %err, "websocket receive error");
                break;
            }
        }
    }

    {
        let mut guard = state.inner.write().await;
        guard.online.remove(&user_id);
    }
    send_task.abort();
    info!(user_id = %user_id, "websocket disconnected");
}

async fn handle_client_frame(
    state: &AppState,
    user_id: &str,
    tx: &mpsc::UnboundedSender<ServerWsFrame>,
    raw_text: &str,
) -> Result<(), String> {
    let frame: ClientWsFrame = serde_json::from_str(raw_text)
        .map_err(|err| format!("invalid client frame JSON: {err}"))?;

    match frame {
        ClientWsFrame::Ping { nonce } => {
            tx.send(ServerWsFrame::Pong { nonce })
                .map_err(|_| "failed to queue pong".to_string())?;
            Ok(())
        }
        ClientWsFrame::SendPacket { to, kind, packet_b64 } => {
            ensure_valid_base64(&packet_b64).map_err(|(_, Json(frame))| match frame {
                ServerWsFrame::Error { message } => message,
                _ => "invalid packet".to_string(),
            })?;

            let packet = QueuedPacket {
                from: user_id.to_string(),
                to: to.clone(),
                kind: kind.clone(),
                packet_b64,
                queued_at_ms: now_ms(),
            };

            let mut guard = state.inner.write().await;
            if let Some(peer_tx) = guard.online.get(&to) {
                peer_tx
                    .send(ServerWsFrame::Packet {
                        from: packet.from.clone(),
                        to: packet.to.clone(),
                        kind: packet.kind.clone(),
                        packet_b64: packet.packet_b64.clone(),
                        queued: false,
                        queued_at_ms: packet.queued_at_ms,
                    })
                    .map_err(|_| "failed to deliver packet to online peer".to_string())?;
            } else {
                guard.offline_queue.entry(to.clone()).or_default().push(packet);
            }

            tx.send(ServerWsFrame::Ack {
                message: format!("packet accepted for {to}"),
            })
            .map_err(|_| "failed to queue ack".to_string())?;

            Ok(())
        }
    }
}

fn ensure_valid_base64(value: &str) -> Result<(), (StatusCode, Json<ServerWsFrame>)> {
    B64.decode(value.as_bytes()).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(ServerWsFrame::Error {
                message: "field must be valid base64".to_string(),
            }),
        )
    })?;
    Ok(())
}

fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

fn init_tracing() {
    let filter = std::env::var("RUST_LOG").unwrap_or_else(|_| "info,tower_http=info".to_string());
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .compact()
        .init();
}

use futures_util::{SinkExt, StreamExt};
