use alloy::transports::http::Client as HttpClient;
use dashmap::DashMap;
use serde_json::json;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct EndpointHealth {
    pub penalty_until: Option<Instant>,
    pub consecutive_failures: u32,
    pub total_failures: u64,
    pub last_checked: Option<Instant>,
}

impl Default for EndpointHealth {
    fn default() -> Self {
        Self {
            penalty_until: None,
            consecutive_failures: 0,
            total_failures: 0,
            last_checked: None,
        }
    }
}

pub struct RpcManager {
    pub rpc_urls: Vec<String>,
    pub ws_urls: Vec<String>,
    health_map: Arc<DashMap<String, EndpointHealth>>,
    http_client: HttpClient,
    penalty_duration: Duration,
}

impl RpcManager {
    pub fn new(rpc_urls: Vec<String>, ws_urls: Vec<String>, http_client: HttpClient) -> Arc<Self> {
        let manager = Arc::new(Self {
            rpc_urls,
            ws_urls,
            health_map: Arc::new(DashMap::new()),
            http_client,
            penalty_duration: Duration::from_secs(30),
        });

        // Khởi tạo trạng thái ban đầu cho các endpoint
        for url in &manager.rpc_urls {
            manager.health_map.insert(url.clone(), EndpointHealth::default());
        }
        for url in &manager.ws_urls {
            manager.health_map.insert(url.clone(), EndpointHealth::default());
        }

        // Khởi động luồng nền thăm dò (Prober) nếu đang chạy trong context Tokio runtime
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let manager_clone = manager.clone();
            handle.spawn(async move {
                manager_clone.background_probe_loop().await;
            });
        }

        manager
    }

    /// Lấy RPC URL đang hoạt động tốt nhất theo đúng thứ tự ưu tiên (Index 0 là ưu tiên cao nhất)
    pub fn get_rpc_url(&self) -> String {
        self.select_best_endpoint(&self.rpc_urls)
    }

    /// Lấy WS URL đang hoạt động tốt nhất theo thứ tự ưu tiên
    #[allow(dead_code)]
    pub fn get_ws_url(&self) -> String {
        self.select_best_endpoint(&self.ws_urls)
    }

    fn select_best_endpoint(&self, list: &[String]) -> String {
        if list.is_empty() {
            return String::new();
        }

        let now = Instant::now();

        // 1. Quét theo thứ tự ưu tiên từ đầu (node chính) đến cuối (node dự phòng)
        for (idx, url) in list.iter().enumerate() {
            let is_penalized = if let Some(entry) = self.health_map.get(url) {
                if let Some(until) = entry.penalty_until {
                    now < until
                } else {
                    false
                }
            } else {
                false
            };

            if !is_penalized {
                if idx > 0 {
                    log::debug!("ℹ️ [RPC Manager] Using fallback node #{}: {}", idx + 1, url);
                }
                return url.clone();
            }
        }

        // 2. Nếu tất cả đều bị phạt tạm thời, trả về node ưu tiên số 1 để thử lại
        log::warn!("⚠️ [RPC Manager] All endpoints currently penalized. Using primary: {}", list[0]);
        list[0].clone()
    }

    /// Đánh dấu một endpoint vừa gặp lỗi kết nối/timeout -> Phạt 30s để chuyển sang node tiếp theo
    pub fn record_failure(&self, endpoint: &str) {
        let now = Instant::now();
        let mut entry = self.health_map.entry(endpoint.to_string()).or_default();
        entry.consecutive_failures += 1;
        entry.total_failures += 1;
        entry.penalty_until = Some(now + self.penalty_duration);
        entry.last_checked = Some(now);

        log::warn!(
            "⚠️ [RPC FAILOVER] Node '{}' encountered error (streak: {}). Penalized for {}s. Failing over to next priority node.",
            endpoint,
            entry.consecutive_failures,
            self.penalty_duration.as_secs()
        );
    }

    /// Đánh dấu một endpoint gọi thành công -> Xóa phạt ngay lập tức
    pub fn record_success(&self, endpoint: &str) {
        if let Some(mut entry) = self.health_map.get_mut(endpoint) {
            if entry.penalty_until.is_some() || entry.consecutive_failures > 0 {
                log::info!("✅ [RPC RECOVERY] Node '{}' responded successfully. Restored to active priority pool.", endpoint);
                entry.penalty_until = None;
                entry.consecutive_failures = 0;
            }
            entry.last_checked = Some(Instant::now());
        }
    }

    /// Background prober: Cứ mỗi 10 giây ping thăm dò các node đang bị phạt
    /// Ngay khi node ưu tiên cao hơn online lại -> Gỡ phạt ngay để tự động kéo lưu lượng về
    async fn background_probe_loop(&self) {
        let mut interval = tokio::time::interval(Duration::from_secs(10));
        loop {
            interval.tick().await;

            for url in &self.rpc_urls {
                let is_penalized = if let Some(entry) = self.health_map.get(url) {
                    if let Some(until) = entry.penalty_until {
                        Instant::now() < until
                    } else {
                        false
                    }
                } else {
                    false
                };

                if is_penalized && self.probe_endpoint(url).await {
                    self.record_success(url);
                }
            }
        }
    }

    async fn probe_endpoint(&self, url: &str) -> bool {
        let req = json!({
            "jsonrpc": "2.0",
            "method": "eth_blockNumber",
            "params": [],
            "id": 999
        });

        match self.http_client
            .post(url)
            .timeout(Duration::from_secs(2))
            .json(&req)
            .send()
            .await
        {
            Ok(resp) => {
                if resp.status().is_success() {
                    if let Ok(v) = resp.json::<serde_json::Value>().await {
                        return v.get("result").is_some();
                    }
                }
                false
            }
            Err(_) => false,
        }
    }
}
