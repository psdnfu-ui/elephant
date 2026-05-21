//! 远程文件传输（SFTP / FTP），基于 libcurl，编译时静态链接。
//!
//! read/write 操作可通过 `remote` 字段引用已配置的远程连接。

use std::fs;
use std::io::Read;
use std::path::Path;

use crate::remote::RemoteStore;

/// 从远程下载文件到本地。
pub fn download(remote_name: &str, remote_path: &str, local_path: &Path) -> Result<(), String> {
    let store = RemoteStore::load().map_err(|e| format!("加载 remote 配置失败: {e}"))?;
    let cfg = store
        .get(remote_name)
        .ok_or_else(|| format!("remote '{}' 不存在", remote_name))?;

    let user = &cfg.username;
    let pass = cfg.password.as_deref().unwrap_or("");
    let proto = cfg.remote_type.as_str();
    let url = format!("{proto}://{}:{}{}", cfg.host, cfg.port, remote_path);

    eprintln!("    下载: {url}");
    let mut data = Vec::new();
    {
        let mut easy = curl::easy::Easy::new();
        easy.url(&url).map_err(|e| format!("curl set URL: {}", e))?;
        easy.username(user).map_err(|e| format!("curl set user: {}", e))?;
        easy.password(pass).map_err(|e| format!("curl set password: {}", e))?;
        easy.ssl_verify_host(false).ok();
        easy.ssl_verify_peer(false).ok();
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

/// 从本地上传文件到远程。
pub fn upload(remote_name: &str, local_path: &Path, remote_path: &str) -> Result<(), String> {
    let store = RemoteStore::load().map_err(|e| format!("加载 remote 配置失败: {e}"))?;
    let cfg = store
        .get(remote_name)
        .ok_or_else(|| format!("remote '{}' 不存在", remote_name))?;

    let user = &cfg.username;
    let pass = cfg.password.as_deref().unwrap_or("");
    let proto = cfg.remote_type.as_str();
    let url = format!("{proto}://{}:{}{}", cfg.host, cfg.port, remote_path);

    let data = fs::read(local_path).map_err(|e| format!("读取本地文件: {}", e))?;
    eprintln!("    上传: {url}");

    let mut easy = curl::easy::Easy::new();
    easy.url(&url).map_err(|e| format!("curl set URL: {}", e))?;
    easy.username(user).map_err(|e| format!("curl set user: {}", e))?;
    easy.password(pass).map_err(|e| format!("curl set password: {}", e))?;
    easy.ssl_verify_host(false).ok();
    easy.ssl_verify_peer(false).ok();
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
