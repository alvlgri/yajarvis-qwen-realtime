//! Realtime-провайдер Qwen для YaJarvis: колонка слышит и отвечает голосом модели,
//! микрофон, плеер, перебивания, журнал и инструменты остаются у ядра.
//!
//! Контракт ядра (jarvis/core/src/plugin_voice.rs): realtime.open / feed / say / interrupt / close.
//! Обратная связь: HostLink::realtime_event (audio, user, bot, speech_started, working, error,
//! closed) и HostLink::realtime_tool (инструменты Джарвиса для function calling).

use futures_util::{SinkExt, StreamExt};
use jarvis_plugin_sdk::{json, process, Map, Plugin, Response, Value};
use rustls::pki_types::ServerName;
use rustls::ClientConfig;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

const DEFAULT_WS: &str = "wss://token-plan.maas.qwencloudapi.com/api-ws/v1/realtime";
const DEFAULT_MODEL: &str = "qwen-audio-3.0-realtime-plus";
const DEFAULT_VOICE: &str = "longanqian";
const DEFAULT_SILENCE: u64 = 600;
/// Частота голоса Qwen на выходе; ядро принимает 8000..=48000.
const OUT_RATE: u32 = 24_000;
/// Таймаут realtime.open у ядра — 20 с, успеваем отдать ошибку раньше.
const HANDSHAKE: Duration = Duration::from_secs(15);
const DEFAULT_INSTRUCTIONS: &str = "Ты голосовой ассистент Джарвис. Отвечай одно-два коротких предложения \
для слуха: без списков, разметки и смайлов. Числа произноси словами.";

type Ws = WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;

#[derive(Clone)]
struct Cfg {
    key: String,
    url: String,
    model: String,
    voice: String,
    language: String,
    silence: u64,
    instructions: String,
}

enum Cmd {
    Audio(String),
    Speak(String),
    Interrupt,
    Close,
}

#[derive(Default)]
struct State {
    /// После перебивания не отдаём остаток отменённого ответа.
    suppressed: bool,
    /// Дельты текста уже уходили — финал дублировать не нужно.
    bot_streamed: bool,
}

struct Qwen {
    host: process::HostLink,
    cfg: RwLock<Cfg>,
    sessions: Arc<Mutex<HashMap<String, mpsc::UnboundedSender<Cmd>>>>,
}

/// Сессия удаляется из карты при любом выходе из задачи, включая панику.
struct Guard {
    id: String,
    sessions: Arc<Mutex<HashMap<String, mpsc::UnboundedSender<Cmd>>>>,
}

impl Drop for Guard {
    fn drop(&mut self) {
        if let Ok(mut g) = self.sessions.lock() {
            g.remove(&self.id);
        }
    }
}

fn text_of(map: &Map<String, Value>, key: &str, fallback: &str) -> String {
    map.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| fallback.to_owned())
}

fn pick(v: &Value, key: &str) -> Option<String> {
    v.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Панель хранит number как JSON-число: приходит и 600, и 600.0.
fn number(found: Option<&Value>) -> Option<u64> {
    found.and_then(Value::as_f64).map(|x| x.round() as u64)
}

fn cfg_of(settings: &Map<String, Value>) -> Cfg {
    Cfg {
        key: text_of(settings, "api_key", ""),
        url: text_of(settings, "ws_url", DEFAULT_WS),
        model: text_of(settings, "model", DEFAULT_MODEL),
        voice: text_of(settings, "voice", DEFAULT_VOICE),
        language: text_of(settings, "language", "auto"),
        silence: number(settings.get("silence")).unwrap_or(DEFAULT_SILENCE),
        instructions: text_of(settings, "instructions", DEFAULT_INSTRUCTIONS),
    }
}

/// Ядро отдаёт tools плоскими ({type, name, parameters}), Qwen ждёт вложенный OpenAI-формат.
fn openai_tools(list: &Value) -> Vec<Value> {
    let Some(items) = list.as_array() else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|tool| {
            let inner = tool.get("function").filter(|f| f.is_object()).unwrap_or(tool);
            let name = inner.get("name").and_then(Value::as_str)?;
            Some(json!({
                "type": "function",
                "function": {
                    "name": name,
                    "description": inner.get("description").and_then(Value::as_str).unwrap_or_default(),
                    "parameters": inner.get("parameters").cloned().unwrap_or_else(|| json!({"type": "object", "properties": {}})),
                },
            }))
        })
        .collect()
}

fn tls() -> Arc<ClientConfig> {
    static CONFIG: OnceLock<Arc<ClientConfig>> = OnceLock::new();
    CONFIG
        .get_or_init(|| {
            let mut roots = rustls::RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            Arc::new(
                ClientConfig::builder_with_provider(rustls::crypto::ring::default_provider())
                    .with_safe_default_protocol_versions()
                    .expect("совместимые версии TLS")
                    .with_root_certificates(roots)
                    .with_no_client_auth(),
            )
        })
        .clone()
}

/// Хост и порт из «wss://host:port/path» или «host:port»; IPv6 в скобках не поддерживается.
fn host_port(input: &str, default_port: u16) -> Result<(String, u16), String> {
    let rest = input.split_once("://").map_or(input, |(_, tail)| tail);
    let hp = rest.split(['/', '?']).next().unwrap_or(rest);
    if hp.is_empty() || hp.starts_with('[') {
        return Err(format!("Некорректный адрес «{input}»"));
    }
    match hp.split_once(':') {
        Some((h, p)) => Ok((h.to_owned(), p.parse::<u16>().map_err(|_| format!("Некорректный порт в «{input}»"))?)),
        None => Ok((hp.to_owned(), default_port)),
    }
}

fn authority(url: &str) -> Result<(String, u16), String> {
    if !url.starts_with("wss://") {
        return Err("Адрес API должен начинаться с wss://".into());
    }
    host_port(url, 443)
}

/// Прямой TCP или SOCKS5, если включён плагин VPN (право network, ядро 0.11.8+).
async fn dial(host: &process::HostLink, h: &str, p: u16) -> Result<tokio::net::TcpStream, String> {
    let net = host.network().await.unwrap_or_else(|_| json!({}));
    if let Some(proxy) = net.get("socks").and_then(Value::as_str) {
        let (ph, pp) = host_port(proxy, 1080)?;
        let user = net.get("user").and_then(Value::as_str).unwrap_or_default();
        let pass = net.get("pass").and_then(Value::as_str).unwrap_or_default();
        let stream = if user.is_empty() {
            tokio_socks::tcp::Socks5Stream::connect((ph.as_str(), pp), (h, p)).await
        } else {
            tokio_socks::tcp::Socks5Stream::connect_with_auth((ph.as_str(), pp), (h, p), user, pass).await
        }
        .map_err(|e| format!("Через прокси {proxy}: {e}"))?;
        return Ok(stream.into_inner());
    }
    tokio::net::TcpStream::connect((h, p))
        .await
        .map_err(|e| format!("Не подключиться к {h}:{p}: {e}"))
}

async fn connect(cfg: &Cfg, host: &process::HostLink) -> Result<Ws, String> {
    let (h, p) = authority(&cfg.url)?;
    let inner = dial(host, &h, p).await?;
    let name = ServerName::try_from(h.clone()).map_err(|_| format!("Некорректное имя хоста «{h}»"))?;
    let tls = tokio_rustls::TlsConnector::from(tls())
        .connect(name, inner)
        .await
        .map_err(|e| format!("TLS с {h}: {e}"))?;
    let url = format!("{}?model={}", cfg.url.trim_end_matches('/'), cfg.model);
    let (ws, _) = tokio_tungstenite::client_async_with_config(url.as_str(), tls, None)
        .await
        .map_err(|e| format!("WS рукопожатие: {e}"))?;
    Ok(ws)
}

async fn send(ws: &mut Ws, payload: &Value) -> Result<(), String> {
    ws.send(Message::Text(payload.to_string().into()))
        .await
        .map_err(|e| e.to_string())
}

async fn fail(host: &process::HostLink, id: &str, message: &str) {
    let _ = host.realtime_event(id, "error", json!(message), true).await;
}

async fn wait_event(ws: &mut Ws, want: &[&str], secs: u64) -> Result<Value, String> {
    let deadline = tokio::time::sleep(Duration::from_secs(secs));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => return Err("Qwen не ответил на рукопожатие".into()),
            msg = ws.next() => {
                let line = match msg {
                    Some(Ok(Message::Text(t))) => t.as_str().to_owned(),
                    Some(Ok(Message::Close(_))) | None => return Err("Соединение закрыто при рукопожатии".into()),
                    Some(Err(e)) => return Err(format!("Qwen: {e}")),
                    Some(Ok(_)) => continue,
                };
                let v: Value = serde_json::from_str(&line).unwrap_or(Value::Null);
                let kind = v["type"].as_str().unwrap_or("");
                if kind == "error" {
                    return Err(format!("Qwen: {}", v["error"]["message"].as_str().unwrap_or("ошибка")));
                }
                if want.contains(&kind) {
                    return Ok(v);
                }
            }
        }
    }
}

async fn open_session(ws: &mut Ws, cfg: &Cfg, tools: &[Value]) -> Result<(), String> {
    wait_event(ws, &["session.created"], 8).await?;
    let mut session = json!({
        "modalities": ["audio", "text"],
        "voice": cfg.voice,
        "instructions": cfg.instructions,
        "input_audio_format": "pcm",
        "output_audio_format": "pcm",
        "turn_detection": {"type": "server_vad", "threshold": 0.5, "silence_duration_ms": cfg.silence},
        "tools": tools,
    });
    // язык передаём только явным кодом: "auto" и "inherit" модель понимает сама
    if !matches!(cfg.language.as_str(), "" | "auto" | "inherit") {
        session["language"] = json!(cfg.language);
    }
    send(ws, &json!({"type": "session.update", "session": session})).await?;
    wait_event(ws, &["session.updated"], 8).await?;
    Ok(())
}

async fn speak(ws: &mut Ws, text: &str) -> Result<(), String> {
    send(
        ws,
        &json!({"type": "conversation.item.create", "item": {"type": "message", "role": "assistant",
            "content": [{"type": "output_text", "text": text}]}}),
    )
    .await?;
    send(ws, &json!({"type": "response.create", "response": {"modalities": ["audio", "text"]}})).await
}

async fn event(ws: &mut Ws, host: &process::HostLink, id: &str, st: &mut State, line: &str) -> Result<(), String> {
    let v: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(_) => return Ok(()),
    };
    match v["type"].as_str().unwrap_or_default() {
        "response.created" => st.suppressed = false,
        "response.audio.delta" => {
            if !st.suppressed {
                if let Some(delta) = v["delta"].as_str() {
                    let _ = host.realtime_event(id, "audio", json!(delta), false).await;
                }
            }
        }
        "response.audio_transcript.delta" => {
            if let Some(delta) = v["delta"].as_str().filter(|s| !s.is_empty()) {
                st.bot_streamed = true;
                let _ = host.realtime_event(id, "bot", json!(delta), false).await;
            }
        }
        "response.audio_transcript.done" => {
            if !st.bot_streamed {
                if let Some(full) = v["transcript"].as_str() {
                    let _ = host.realtime_event(id, "bot", json!(full), true).await;
                }
            }
            st.bot_streamed = false;
        }
        "conversation.item.input_audio_transcription.delta" => {
            if let Some(delta) = v["delta"].as_str().filter(|s| !s.is_empty()) {
                let _ = host.realtime_event(id, "user", json!(delta), false).await;
            }
        }
        "conversation.item.input_audio_transcription.completed" => {
            if let Some(full) = v["transcript"].as_str().filter(|s| !s.is_empty()) {
                let _ = host.realtime_event(id, "user", json!(full), true).await;
            }
        }
        "input_audio_buffer.speech_started" => {
            st.suppressed = true;
            let _ = host.realtime_event(id, "speech_started", Value::Null, true).await;
        }
        "response.function_call_arguments.done" => {
            let name = v["name"].as_str().unwrap_or_default().to_owned();
            if name.is_empty() {
                return Ok(());
            }
            let call_id = v["call_id"].as_str().unwrap_or_default().to_owned();
            let args = v["arguments"]
                .as_str()
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_else(|| json!({}));
            let _ = host.realtime_event(id, "working", json!(1), false).await;
            let output = match host.realtime_tool(id, &name, args).await {
                Ok(result) => result,
                Err(e) => json!({"error": e}).to_string(),
            };
            let _ = host.realtime_event(id, "working", json!(-1), false).await;
            send(
                ws,
                &json!({"type": "conversation.item.create",
                    "item": {"type": "function_call_output", "call_id": call_id, "output": output}}),
            )
            .await?;
            send(ws, &json!({"type": "response.create", "response": {"modalities": ["audio", "text"]}})).await?;
        }
        "error" => {
            let message = v["error"]["message"].as_str().unwrap_or("ошибка Qwen").to_owned();
            let _ = host.realtime_event(id, "error", json!(message), true).await;
        }
        _ => {}
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run(
    host: process::HostLink,
    cfg: Cfg,
    tools: Vec<Value>,
    id: String,
    mut rx: mpsc::UnboundedReceiver<Cmd>,
    ready: oneshot::Sender<Result<(), String>>,
    sessions: Arc<Mutex<HashMap<String, mpsc::UnboundedSender<Cmd>>>>,
) {
    let _guard = Guard { id: id.clone(), sessions };
    // До готовности ошибка уходит ядру как ответ realtime.open — не дублируем её событием.
    let mut ws = match connect(&cfg, &host).await {
        Ok(ws) => ws,
        Err(e) => {
            eprintln!("qwen-realtime: {e}");
            let _ = ready.send(Err(e));
            return;
        }
    };
    if let Err(e) = open_session(&mut ws, &cfg, &tools).await {
        eprintln!("qwen-realtime: {e}");
        let _ = ready.send(Err(e));
        return;
    }
    let _ = ready.send(Ok(()));
    let mut st = State::default();
    loop {
        tokio::select! {
            cmd = rx.recv() => {
                let stop = match cmd {
                    None | Some(Cmd::Close) => true,
                    Some(Cmd::Audio(pcm)) => send(&mut ws, &json!({"type": "input_audio_buffer.append", "audio": pcm})).await.is_err(),
                    Some(Cmd::Speak(text)) => { st.suppressed = false; speak(&mut ws, &text).await.is_err() }
                    Some(Cmd::Interrupt) => { st.suppressed = true; send(&mut ws, &json!({"type": "response.cancel"})).await.is_err() }
                };
                if stop {
                    break;
                }
            }
            msg = ws.next() => {
                match msg {
                    None => { fail(&host, &id, "Qwen закрыл соединение").await; break; }
                    Some(Err(e)) => { fail(&host, &id, &e.to_string()).await; break; }
                    Some(Ok(Message::Text(t))) => {
                        if event(&mut ws, &host, &id, &mut st, t.as_str()).await.is_err() {
                            fail(&host, &id, "Не отправить ответ в Qwen").await;
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) => { fail(&host, &id, "Qwen закрыл соединение").await; break; }
                    Some(Ok(_)) => {}
                }
            }
        }
    }
    let _ = ws.close(None).await;
}

impl Qwen {
    fn leave(&self, id: &str) {
        if let Some(tx) = self.sessions.lock().unwrap().remove(id) {
            let _ = tx.send(Cmd::Close);
        }
    }

    async fn open(&self, params: Value) -> Result<Value, String> {
        let id = params
            .get("id")
            .and_then(Value::as_str)
            .ok_or("Нет id разговора")?
            .to_owned();
        let mut cfg = self.cfg.read().unwrap().clone();
        for key in ["model", "voice", "language", "instructions"] {
            if let Some(v) = pick(&params, key) {
                match key {
                    "model" => cfg.model = v,
                    "voice" => cfg.voice = v,
                    "language" => cfg.language = v,
                    _ => cfg.instructions = v,
                }
            }
        }
        if let Some(opts) = params.get("profile").and_then(|p| p.get("options")) {
            for key in ["model", "voice", "language", "instructions"] {
                if let Some(v) = pick(opts, key) {
                    match key {
                        "model" => cfg.model = v,
                        "voice" => cfg.voice = v,
                        "language" => cfg.language = v,
                        _ => cfg.instructions = v,
                    }
                }
            }
            if let Some(ms) = number(opts.get("silence")) {
                cfg.silence = ms.clamp(200, 1500);
            }
        }
        if cfg.key.is_empty() {
            return Err("Укажите API-ключ Qwen в настройках плагина".into());
        }
        let model = cfg.model.clone();
        let tools = openai_tools(params.get("tools").unwrap_or(&Value::Null));
        let (tx, rx) = mpsc::unbounded_channel();
        self.sessions.lock().unwrap().insert(id.clone(), tx);
        let (done_tx, done_rx) = oneshot::channel();
        let host = self.host.clone();
        let sessions = self.sessions.clone();
        tokio::spawn(async move {
            run(host, cfg, tools, id, rx, done_tx, sessions).await;
        });
        let result = tokio::time::timeout(HANDSHAKE, done_rx).await;
        let reply = match result {
            Err(_) => Err("Qwen не подтвердил сессию за 15 с — проверьте адрес API, ключ и сеть".into()),
            Ok(Err(_)) => Err("Соединение с Qwen разорвано при подключении".into()),
            Ok(Ok(Err(e))) => Err(e),
            Ok(Ok(Ok(()))) => Ok(json!({"rate": OUT_RATE, "model": model})),
        };
        if reply.is_err() {
            self.leave(&id);
        }
        reply
    }

    async fn dispatch(&self, method: &str, params: Value) -> Result<Value, String> {
        match method {
            "realtime.open" => self.open(params).await,
            "realtime.feed" => {
                let id = params.get("id").and_then(Value::as_str).unwrap_or_default();
                let pcm = params.get("pcm").and_then(Value::as_str).unwrap_or_default().to_owned();
                if !pcm.is_empty() {
                    let guard = self.sessions.lock().unwrap();
                    if let Some(tx) = guard.get(id) {
                        let _ = tx.send(Cmd::Audio(pcm));
                    }
                }
                Ok(Value::Null)
            }
            "realtime.say" => {
                let id = params.get("id").and_then(Value::as_str).unwrap_or_default();
                let text = params.get("text").and_then(Value::as_str).unwrap_or_default().to_owned();
                let guard = self.sessions.lock().unwrap();
                if let Some(tx) = guard.get(id) {
                    let _ = tx.send(Cmd::Speak(text));
                }
                Ok(Value::Null)
            }
            "realtime.interrupt" | "realtime.preview" => {
                let id = params.get("id").and_then(Value::as_str).unwrap_or_default();
                if method == "realtime.interrupt" {
                    let guard = self.sessions.lock().unwrap();
                    if let Some(tx) = guard.get(id) {
                        let _ = tx.send(Cmd::Interrupt);
                    }
                }
                Ok(Value::Null)
            }
            "realtime.close" => {
                let id = params.get("id").and_then(Value::as_str).unwrap_or_default().to_owned();
                self.leave(&id);
                Ok(Value::Null)
            }
            _ => Ok(Value::Null),
        }
    }
}

impl Plugin for Qwen {
    fn request(&self, method: &str, params: Value) -> Response<'_> {
        let name = method.to_owned();
        Box::pin(async move { self.dispatch(&name, params).await })
    }

    fn configure(&self, settings: Map<String, Value>) {
        *self.cfg.write().unwrap() = cfg_of(&settings);
    }

    fn stop(&self) {
        if let Ok(mut guard) = self.sessions.lock() {
            for (_, tx) in guard.drain() {
                let _ = tx.send(Cmd::Close);
            }
        }
    }
}

#[tokio::main(worker_threads = 2)]
async fn main() -> std::io::Result<()> {
    process::serve_rpc(|init, host| {
        let cfg = cfg_of(&init.settings);
        Ok(Box::new(Qwen {
            host,
            cfg: RwLock::new(cfg),
            sessions: Arc::default(),
        }))
    })
    .await
}
