use bytes::Bytes;
use http_body_util::{BodyExt, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode, Uri};
use hyper_tls::HttpsConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioIo;
use std::collections::HashMap;
use std::convert::Infallible;
use std::env;
use std::fs;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::{RwLock, broadcast};
use tracing::{error, info, warn};

const BUFFER_SIZE: usize = 188;
const BROADCAST_CHANNEL_SIZE: usize = 1024;

type BoxBody = http_body_util::combinators::BoxBody<Bytes, Infallible>;

#[derive(Debug, Clone)]
struct StreamConfig {
	id: String,
	upstream_url: String,
}

struct StreamState {
	sender: broadcast::Sender<Vec<u8>>,
	_task_handle: tokio::task::JoinHandle<()>,
}

type StreamMap = Arc<RwLock<HashMap<String, Arc<StreamState>>>>;
type ConfigMap = Arc<HashMap<String, StreamConfig>>;

async fn fetch_upstream_stream(upstream_url: String, sender: broadcast::Sender<Vec<u8>>, stream_id: String, stream_map: StreamMap) {
	info!("Starting upstream fetch for: {}", upstream_url);

	let https = HttpsConnector::new();
	let client = Client::builder(hyper_util::rt::TokioExecutor::new()).build(https);

	let mut current_url = match upstream_url.parse::<Uri>() {
		Ok(uri) => uri,
		Err(e) => {
			error!("Invalid upstream URL {}: {}", upstream_url, e);
			return;
		}
	};

	for redirect_count in 0..5 {
		let request = match Request::builder().method(Method::GET).uri(current_url.clone()).body(String::new()) {
			Ok(req) => req,
			Err(e) => {
				error!("Failed to build request: {}", e);
				return;
			}
		};

		let response = match client.request(request).await {
			Ok(resp) => resp,
			Err(e) => {
				error!("Failed to connect to upstream {}: {}", current_url, e);
				return;
			}
		};

		let status = response.status();

		if status.is_redirection() {
			if let Some(location) = response.headers().get("location") {
				match location.to_str() {
					Ok(loc) => {
						info!("Following redirect {} -> {}", current_url, loc);
						current_url = match loc.parse::<Uri>() {
							Ok(uri) => uri,
							Err(e) => {
								error!("Invalid redirect URL {}: {}", loc, e);
								return;
							}
						};
						continue;
					}
					Err(e) => {
						error!("Invalid location header: {}", e);
						return;
					}
				}
			} else {
				error!("Redirect response without location header");
				return;
			}
		}

		if !status.is_success() {
			error!("Upstream returned error status: {}", status);
			return;
		}

		info!("Connected to upstream (after {} redirects): {}", redirect_count, current_url);

		let mut body = response.into_body();
		let mut buffer = Vec::with_capacity(BUFFER_SIZE);

		loop {
			match body.frame().await {
				Some(Ok(frame)) => {
					if let Some(chunk) = frame.data_ref() {
						for byte in chunk.iter() {
							buffer.push(*byte);

							if buffer.len() == BUFFER_SIZE {
								if sender.receiver_count() == 0 {
									info!("No more clients, stopping upstream fetch for stream {}", stream_id);
									let mut streams = stream_map.write().await;
									streams.remove(&stream_id);
									info!("Removed stream {} from map", stream_id);
									return;
								}

								if let Err(e) = sender.send(buffer.clone()) {
									warn!("Failed to send buffer to clients: {}", e);
									let mut streams = stream_map.write().await;
									streams.remove(&stream_id);
									return;
								}

								buffer.clear();
							}
						}
					}
				}
				Some(Err(e)) => {
					error!("Error reading from upstream: {}", e);
					let mut streams = stream_map.write().await;
					streams.remove(&stream_id);
					return;
				}
				None => {
					info!("Upstream stream ended");
					let mut streams = stream_map.write().await;
					streams.remove(&stream_id);
					return;
				}
			}
		}
	}

	error!("Too many redirects (>5) for {}", upstream_url);
}

async fn get_or_create_stream(stream_id: &str, stream_map: StreamMap, config_map: ConfigMap) -> Option<Arc<StreamState>> {
	let stream_config = config_map.get(stream_id)?;

	{
		let streams = stream_map.read().await;
		if let Some(state) = streams.get(stream_id) {
			if state.sender.receiver_count() > 0 || !state._task_handle.is_finished() {
				return Some(state.clone());
			}
			info!("Found dead stream {}, will recreate", stream_id);
		}
	}

	{
		let mut streams = stream_map.write().await;
		streams.remove(stream_id);
	}

	let (tx, _rx) = broadcast::channel(BROADCAST_CHANNEL_SIZE);
	let tx_clone = tx.clone();
	let upstream_url = stream_config.upstream_url.clone();
	let stream_id_clone = stream_id.to_string();
	let stream_map_clone = stream_map.clone();

	let task_handle = tokio::spawn(async move {
		fetch_upstream_stream(upstream_url, tx_clone, stream_id_clone.clone(), stream_map_clone).await;
		info!("Stream {} task ended", stream_id_clone);
	});

	let state = Arc::new(StreamState { sender: tx, _task_handle: task_handle });

	{
		let mut streams = stream_map.write().await;
		streams.insert(stream_id.to_string(), state.clone());
	}

	Some(state)
}

async fn handle_stream_request(stream_id: String, stream_map: StreamMap, config_map: ConfigMap) -> Result<Response<BoxBody>, Infallible> {
	info!("Client requesting stream: {}", stream_id);

	let state = match get_or_create_stream(&stream_id, stream_map.clone(), config_map).await {
		Some(state) => state,
		None => {
			warn!("Stream not found in config: {}", stream_id);
			let body = http_body_util::Full::new(Bytes::from("Stream not found")).map_err(|never| match never {}).boxed();
			return Ok(Response::builder().status(StatusCode::NOT_FOUND).body(body).unwrap());
		}
	};

	let mut receiver = state.sender.subscribe();

	let stream = async_stream::stream! {
		loop {
			match receiver.recv().await {
				Ok(buffer) => {
					yield Ok(Frame::data(Bytes::from(buffer)));
				}
				Err(broadcast::error::RecvError::Lagged(skipped)) => {
					warn!("Client lagged, skipped {} messages", skipped);
					continue;
				}
				Err(broadcast::error::RecvError::Closed) => {
					info!("Stream closed");
					break;
				}
			}
		}
	};

	let body = StreamBody::new(stream).boxed();

	Ok(Response::builder().status(StatusCode::OK).header("Content-Type", "video/mp2t").header("Cache-Control", "no-cache").body(body).unwrap())
}

async fn handle_request(req: Request<Incoming>, stream_map: StreamMap, config_map: ConfigMap, prefix: Arc<Option<String>>) -> Result<Response<BoxBody>, Infallible> {
	let path = req.uri().path().trim_start_matches('/');

	if path.is_empty() {
		let body = http_body_util::Full::new(Bytes::from("http-relay is running")).map_err(|never| match never {}).boxed();
		return Ok(Response::builder().status(StatusCode::OK).body(body).unwrap());
	}

	let stream_id = if let Some(ref prefix_str) = *prefix {
		if let Some(stripped) = path.strip_prefix(&format!("{}/", prefix_str)) {
			stripped.to_string()
		} else {
			let body = http_body_util::Full::new(Bytes::from("Invalid path - prefix required")).map_err(|never| match never {}).boxed();
			return Ok(Response::builder().status(StatusCode::NOT_FOUND).body(body).unwrap());
		}
	} else {
		path.to_string()
	};

	handle_stream_request(stream_id, stream_map, config_map).await
}

fn parse_m3u(content: &str) -> Result<Vec<StreamConfig>, Box<dyn std::error::Error>> {
	let mut streams = Vec::new();
	let lines: Vec<&str> = content.lines().collect();

	let mut i = 0;
	while i < lines.len() {
		let line = lines[i].trim();

		if line.starts_with("#EXTINF:") {
			if let Some(tvg_id) = extract_tvg_id(line) {
				if i + 1 < lines.len() {
					let url = lines[i + 1].trim();
					if !url.is_empty() && !url.starts_with('#') {
						streams.push(StreamConfig { id: tvg_id, upstream_url: url.to_string() });
					}
				}
			}
		}
		i += 1;
	}

	Ok(streams)
}

fn extract_tvg_id(line: &str) -> Option<String> {
	if let Some(start) = line.find("tvg-id=\"") {
		let start_pos = start + 8; // length of 'tvg-id="'
		if let Some(end) = line[start_pos..].find('"') {
			return Some(line[start_pos..start_pos + end].to_string());
		}
	}
	None
}

fn load_config(config_path: &str) -> Result<Vec<StreamConfig>, Box<dyn std::error::Error>> {
	let config_content = fs::read_to_string(config_path)?;

	if config_content.starts_with("#EXTM3U") || config_content.contains("#EXTINF") {
		parse_m3u(&config_content)
	} else {
		Err("Only M3U format is supported. File must start with #EXTM3U".into())
	}
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
	tracing_subscriber::fmt::init();

	let config_path = env::var("HTTP_RELAY_CONF").unwrap_or_else(|_| "streams.m3u".to_string());
	info!("Loading config from: {}", config_path);

	let streams = load_config(&config_path)?;
	info!("Loaded {} stream(s) from config", streams.len());

	let mut config_map = HashMap::new();
	for stream in streams {
		info!("Registered stream: {} -> {}", stream.id, stream.upstream_url);
		config_map.insert(stream.id.clone(), stream);
	}
	let config_map: ConfigMap = Arc::new(config_map);

	let stream_map: StreamMap = Arc::new(RwLock::new(HashMap::new()));

	let prefix = env::var("HTTP_RELAY_PREFIX").ok();
	if let Some(ref p) = prefix {
		info!("Using URL prefix: /{}/", p);
	} else {
		info!("No URL prefix configured");
	}
	let prefix = Arc::new(prefix);

	let port = env::var("HTTP_RELAY_PORT").unwrap_or_else(|_| "8081".to_string()).parse::<u16>()?;

	let addr = SocketAddr::from(([0, 0, 0, 0], port));

	let listener = TcpListener::bind(addr).await?;
	info!("http-relay listening on http://{}", addr);

	loop {
		let (stream, _) = listener.accept().await?;
		let io = TokioIo::new(stream);

		let stream_map = stream_map.clone();
		let config_map = config_map.clone();
		let prefix = prefix.clone();

		tokio::task::spawn(async move {
			let service = service_fn(move |req| {
				let stream_map = stream_map.clone();
				let config_map = config_map.clone();
				let prefix = prefix.clone();
				async move { handle_request(req, stream_map, config_map, prefix).await }
			});

			if http1::Builder::new().serve_connection(io, service).await.is_err() {
				//error!("Error serving connection: {:?}", err);
			}
		});
	}
}
