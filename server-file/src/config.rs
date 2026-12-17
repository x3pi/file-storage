use anyhow::{Context, Result};
use alloy::primitives::Address;
use sha2::{Digest, Sha256};

pub struct AppConfig {
    #[allow(dead_code)]
    pub rpc_url: String, // Endpoint HTTP chính / fallback
    pub rpc_urls: Vec<String>, // Danh sách toàn bộ các RPC HTTP theo thứ tự ưu tiên
    #[allow(dead_code)]
    pub rpc_url_ws: String, // Endpoint WS chính
    pub ws_urls: Vec<String>, // Danh sách toàn bộ các WS theo thứ tự ưu tiên
    pub registry_address: Address,
    pub private_key: String,
    pub storage_root: String,
    pub session_timeout_seconds: u64,
    pub wt_addr: String, // WebTransport server address (replaces http_addr)
    pub admin_log_password_hash: String,
}

impl AppConfig {
    pub fn from_env() -> Result<Self> {
        if let Ok(env_file) = std::env::var("ENV_FILE") {
            let _ = dotenv::from_filename(&env_file);
        } else {
            dotenv::dotenv().ok();
        }

        let raw_pass = std::env::var("ADMIN_LOG_PASSWORD")
            .context("Missing required environment variable: ADMIN_LOG_PASSWORD")?;
        let admin_log_password_hash = hex::encode(Sha256::digest(raw_pass.as_bytes()));

        // Hỗ trợ RPC_URLS (nhiều URL cách nhau bởi dấu phẩy) hoặc RPC_URL (1 URL)
        let rpc_urls: Vec<String> = if let Ok(urls_str) = std::env::var("RPC_URLS") {
            urls_str
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        } else if let Ok(url_str) = std::env::var("RPC_URL") {
            url_str
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        } else {
            return Err(anyhow::anyhow!("Missing required environment variable: RPC_URL or RPC_URLS"));
        };

        if rpc_urls.is_empty() {
            return Err(anyhow::anyhow!("No valid RPC URLs configured"));
        }
        let rpc_url = rpc_urls[0].clone();

        // Hỗ trợ WS_URLS (nhiều URL cách nhau bởi dấu phẩy) hoặc RPC_URL_WS (1 URL)
        let ws_urls: Vec<String> = if let Ok(urls_str) = std::env::var("WS_URLS") {
            urls_str
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        } else if let Ok(url_str) = std::env::var("RPC_URL_WS") {
            url_str
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        } else {
            vec![]
        };
        let rpc_url_ws = ws_urls.first().cloned().unwrap_or_else(|| rpc_url.replace("http", "ws"));

        let contract_address_str = std::env::var("CONTRACT_ADDRESS")
            .context("Missing required environment variable: CONTRACT_ADDRESS")?;
        let registry_address: Address = contract_address_str
            .parse()
            .with_context(|| format!("Invalid CONTRACT_ADDRESS '{}'", contract_address_str))?;
        let private_key = std::env::var("PRIVATE_KEY")
            .context("Missing required environment variable: PRIVATE_KEY")?;
        let storage_root = std::env::var("STORAGE_ROOT")
            .context("Missing required environment variable: STORAGE_ROOT")?;
        let session_timeout_str = std::env::var("SESSION_TIMEOUT_SECONDS")
            .context("Missing required environment variable: SESSION_TIMEOUT_SECONDS")?;
        let session_timeout_seconds: u64 = session_timeout_str
            .parse()
            .with_context(|| format!("Invalid SESSION_TIMEOUT_SECONDS '{}'", session_timeout_str))?;
        let wt_addr = std::env::var("HTTP_ADDR")
            .context("Missing required environment variable: HTTP_ADDR")?;

        Ok(Self {
            rpc_url,
            rpc_urls,
            rpc_url_ws,
            ws_urls,
            registry_address,
            private_key,
            storage_root,
            session_timeout_seconds,
            wt_addr,
            admin_log_password_hash,
        })
    }
}