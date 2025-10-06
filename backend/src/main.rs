use std::collections::VecDeque;
use std::sync::Arc;

use dashmap::DashMap;
use futures::StreamExt;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::accept_async;
use tokio::net::TcpListener;

#[derive(Debug, Deserialize)]
struct Trade {
    token_address: String,
    price_in_sol: f64,
    block_time: Option<String>,
    tx_hash: Option<String>,
}

#[derive(Debug, Serialize)]
struct RsiMsg {
    token_address: String,
    rsi: f64,
    timestamp: String,
    price_in_sol: f64,
}

struct TokenState {
    prices: VecDeque<f64>,
    window_size: usize,
}

impl TokenState {
    fn new(window_size: usize) -> Self {
        Self {
            prices: VecDeque::with_capacity(window_size + 1),
            window_size,
        }
    }

    fn push_price(&mut self, price: f64) {
        if self.prices.len() >= self.window_size {
            self.prices.pop_front();
        }
        self.prices.push_back(price);
    }

    fn can_compute(&self) -> bool {
        self.prices.len() >= self.window_size
    }

    fn compute_rsi(&self) -> Option<f64> {
        if self.prices.len() < self.window_size {
            return None;
        }
        let mut gains = 0.0;
        let mut losses = 0.0;
        let mut iter = self.prices.iter();
        let mut prev = *iter.next().unwrap();
        for &p in iter {
            let diff = p - prev;
            if diff > 0.0 {
                gains += diff;
            } else {
                losses += -diff;
            }
            prev = p;
        }
        let n = self.window_size as f64;
        let avg_gain = gains / n;
        let avg_loss = losses / n;
        if avg_loss == 0.0 {
            Some(100.0)
        } else {
            let rs = avg_gain / avg_loss;
            Some(100.0 - (100.0 / (1.0 + rs)))
        }
    }
}

#[tokio::main]
async fn main() {
    let (btx, _) = broadcast::channel::<String>(1024);
    tokio::spawn(run_ws_server(btx.clone()));

    let brokers = "localhost:9092";
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", "rsi-processor-group")
        .create()
        .expect("Consumer create failed");

    consumer.subscribe(&["trade-data"]).expect("subscribe failed");

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .expect("Producer create failed");

    let states: Arc<DashMap<String, TokenState>> = Arc::new(DashMap::new());
    let window = 14usize;

    let mut stream = consumer.stream();

    println!("RSI processor running, consuming trade-data...");

    while let Some(res) = stream.next().await {
        match res {
            Ok(msg) => {
                if let Some(payload) = msg.payload_view::<str>().ok().flatten() {
                    let parsed: Result<Trade, _> = serde_json::from_str(payload);
                    if let Ok(trade) = parsed {
                        let token = trade.token_address.clone();
                        let price = trade.price_in_sol;
                        let mut entry = states
                            .entry(token.clone())
                            .or_insert_with(|| TokenState::new(window));
                        entry.push_price(price);
                        if entry.can_compute() {
                            if let Some(rsi) = entry.compute_rsi() {
                                let rsi_msg = RsiMsg {
                                    token_address: token.clone(),
                                    rsi,
                                    timestamp: chrono::Utc::now().to_rfc3339(),
                                    price_in_sol: price,
                                };
                                let payload = serde_json::to_string(&rsi_msg).unwrap();
                                // send to topic
                                let _ = producer
                                    .send(
                                        FutureRecord::to("rsi-data")
                                            .payload(&payload)
                                            .key(&token),
                                        0,
                                    )
                                    .await;
                                // broadcast to WS clients
                                let _ = btx.send(payload);
                            }
                        }
                    } else {
                        eprintln!("Trade parse error: {:?}", parsed.err());
                    }
                }
                let _ = consumer.commit_message(&msg, rdkafka::consumer::CommitMode::Async);
            }
            Err(e) => {
                eprintln!("Kafka error: {:?}", e);
            }
        }
    }
}

async fn run_ws_server(tx: broadcast::Sender<String>) {
    let addr = "0.0.0.0:9001";
    let listener = TcpListener::bind(addr).await.expect("bind ws");
    println!("WebSocket server listening on ws://{}", addr);
    while let Ok((stream, _)) = listener.accept().await {
        let tx_inner = tx.clone();
        tokio::spawn(async move {
            if let Ok(ws) = accept_async(stream).await {
                println!("WS client connected");
                let (mut ws_sender, mut ws_receiver) = ws.split();
                let mut rx = tx_inner.subscribe();

                // Forward broadcast -> ws
                let send_task = tokio::spawn(async move {
                    loop {
                        match rx.recv().await {
                            Ok(msg) => {
                                if ws_sender.send(WsMessage::Text(msg)).await.is_err() {
                                    break;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                });

                // Drain client messages (ignored)
                let recv_task = tokio::spawn(async move {
                    while let Some(Ok(_m)) = ws_receiver.next().await {
                        // ignore
                    }
                });

                let _ = tokio::join!(send_task, recv_task);
                println!("WS client disconnected");
            } else {
                eprintln!("WS handshake failed");
            }
        });
    }
}
