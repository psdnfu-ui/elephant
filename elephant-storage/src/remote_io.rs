//! 远程数据传输：SFTP / FTP。
//!
//! SFTP/FTP 基于 libcurl 静态链接。
//! v0.6.0+ 支持超时、重试、容错策略。

use std::fs;
use std::io::Read;
use std::path::Path;
use std::time::Duration;


use crate::remote::{RemoteConfig, RemoteStore};

// ── SFTP / FTP（libcurl）──

pub fn download(remote_name: &str, remote_path: &str, local_path: &Path) -> Result<(), String> {
    let store = RemoteStore::load().map_err(|e| format!("加载 remote 配置失败: {e}"))?;
    let cfg = store.get(remote_name).ok_or_else(|| format!("remote '{}' 不存在", remote_name))?;

    with_retry(cfg, || download_once(cfg, remote_path, local_path))
}


/// 校验文件哈希。
pub fn verify_file(path: &Path, expected_hash: &str, _algo: &str) -> Result<(), String> {
    use sha2::Digest;
    let mut file = std::fs::File::open(path).map_err(|e| format!("打开失败: {}", e))?;
    let mut hasher = sha2::Sha256::new();
    std::io::copy(&mut file, &mut hasher).map_err(|e| format!("读取失败: {}", e))?;
    let actual = format!("{:x}", hasher.finalize());
    if actual != expected_hash {
        return Err(format!("校验失败: 期望 {} 实际 {}", expected_hash, actual));
    }
    eprintln!("    ✓ 校验通过 (SHA256)");
    Ok(())
}

fn download_once(cfg: &RemoteConfig, remote_path: &str, local_path: &Path) -> Result<(), String> {
    let user = &cfg.username;
    let pass = cfg.get_password();
    let proto = cfg.remote_type.as_str();
    let url = format!("{proto}://{}:{}{}", cfg.host, cfg.port, remote_path);

    eprintln!("    下载: {url}");
    let mut data = Vec::new();
    {
        let mut easy = build_curl(cfg, &url, user, &pass)?;
        let mut transfer = easy.transfer();
        transfer
            .write_function(|chunk| {
                data.extend_from_slice(chunk);
                Ok(chunk.len())
            })
            .map_err(|e| format!("curl write: {}", e))?;
        transfer.perform().map_err(|e| format!("curl 下载失败: {}", e))?;
    }
    fs::write(local_path, &data).map_err(|e| format!("写入本地文件: {}", e))?;
    Ok(())
}

pub fn upload(remote_name: &str, local_path: &Path, remote_path: &str) -> Result<(), String> {
    let store = RemoteStore::load().map_err(|e| format!("加载 remote 配置失败: {e}"))?;
    let cfg = store.get(remote_name).ok_or_else(|| format!("remote '{}' 不存在", remote_name))?;

    with_retry(cfg, || upload_once(cfg, local_path, remote_path))
}

fn upload_once(cfg: &RemoteConfig, local_path: &Path, remote_path: &str) -> Result<(), String> {
    let user = &cfg.username;
    let pass = cfg.get_password();
    let proto = cfg.remote_type.as_str();
    let url = format!("{proto}://{}:{}{}", cfg.host, cfg.port, remote_path);

    let data = fs::read(local_path).map_err(|e| format!("读取本地文件: {}", e))?;
    eprintln!("    上传: {url}");

    let mut easy = build_curl(cfg, &url, user, &pass)?;
    easy.upload(true).map_err(|e| format!("curl set upload: {}", e))?;
    easy.in_filesize(data.len() as u64).ok();

    let mut cursor = std::io::Cursor::new(data);
    {
        let mut transfer = easy.transfer();
        transfer
            .read_function(|buf| Ok(cursor.read(buf).unwrap_or(0)))
            .map_err(|e| format!("curl read: {}", e))?;
        transfer.perform().map_err(|e| format!("curl 上传失败: {}", e))?;
    }
    Ok(())
}

/// 构建带超时配置的 curl Easy handle。
fn build_curl(cfg: &RemoteConfig, url: &str, user: &str, pass: &str) -> Result<curl::easy::Easy, String> {
    let mut easy = curl::easy::Easy::new();
    easy.url(url).map_err(|e| format!("curl set URL: {}", e))?;
    easy.username(user).map_err(|e| format!("curl set user: {}", e))?;
    easy.password(pass).map_err(|e| format!("curl set password: {}", e))?;
    easy.ssl_verify_host(false).ok();
    easy.ssl_verify_peer(false).ok();
    easy.connect_timeout(Duration::from_secs(cfg.connect_timeout_secs))
        .map_err(|e| format!("curl set connect_timeout: {}", e))?;
    easy.timeout(Duration::from_secs(cfg.read_timeout_secs))
        .map_err(|e| format!("curl set timeout: {}", e))?;
    Ok(easy)
}

// ── 重试 / 容错 ──

/// 带重试和容错策略的执行包装。
fn with_retry<T, F>(cfg: &RemoteConfig, mut f: F) -> Result<T, String>
where
    F: FnMut() -> Result<T, String>,
{
    let max = cfg.max_retries;
    for attempt in 0..=max {
        match f() {
            Ok(v) => return Ok(v),
            Err(e) => {
                if attempt < max {
                    eprintln!(
                        "    ⚠ 第 {}/{} 次重试 ({}s 后): {}",
                        attempt + 1,
                        max,
                        cfg.retry_delay_secs,
                        e
                    );
                    std::thread::sleep(Duration::from_secs(cfg.retry_delay_secs));
                } else if cfg.fault_tolerant {
                    eprintln!("    ⚠ 容错模式：连接最终失败，返回空结果 ({e})");
                    // 容错模式下返回一个默认值（由调用方处理）
                    return Err(format!("[容错] {e}"));
                } else {
                    return Err(e);
                }
            }
        }
    }
    unreachable!()
}


