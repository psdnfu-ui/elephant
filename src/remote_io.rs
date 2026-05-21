//! 远程数据传输：SFTP / FTP / MySQL。
//!
//! SFTP/FTP 基于 libcurl 静态链接，MySQL 基于 mysql crate。

use std::fs;
use std::io::Read;
use std::path::Path;

use mysql::prelude::Queryable;

use crate::remote::RemoteStore;

// ── SFTP / FTP（libcurl）──

pub fn download(remote_name: &str, remote_path: &str, local_path: &Path) -> Result<(), String> {
    let store = RemoteStore::load().map_err(|e| format!("加载 remote 配置失败: {e}"))?;
    let cfg = store.get(remote_name).ok_or_else(|| format!("remote '{}' 不存在", remote_name))?;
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
        transfer.write_function(|chunk| { data.extend_from_slice(chunk); Ok(chunk.len()) })
            .map_err(|e| format!("curl write: {}", e))?;
        transfer.perform().map_err(|e| format!("curl 下载失败: {}", e))?;
    }
    fs::write(local_path, &data).map_err(|e| format!("写入本地文件: {}", e))?;
    Ok(())
}

pub fn upload(remote_name: &str, local_path: &Path, remote_path: &str) -> Result<(), String> {
    let store = RemoteStore::load().map_err(|e| format!("加载 remote 配置失败: {e}"))?;
    let cfg = store.get(remote_name).ok_or_else(|| format!("remote '{}' 不存在", remote_name))?;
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
        transfer.read_function(|buf| Ok(cursor.read(buf).unwrap_or(0)))
            .map_err(|e| format!("curl read: {}", e))?;
        transfer.perform().map_err(|e| format!("curl 上传失败: {}", e))?;
    }
    Ok(())
}

// ── MySQL ──

pub fn query_mysql(remote_name: &str, query: &str) -> Result<(Vec<String>, Vec<Vec<String>>), String> {
    let mut conn = mysql_connect(remote_name)?;
    let rows: Vec<mysql::Row> = conn.query(query).map_err(|e| format!("MySQL 查询失败: {e}"))?;
    let columns: Vec<String> = rows.first()
        .map(|r| r.columns_ref().iter().map(|c| c.name_str().to_string()).collect())
        .unwrap_or_default();
    let str_rows: Vec<Vec<String>> = rows.iter()
        .map(|row| (0..columns.len()).map(|i| mysql_value_to_string(&row[i])).collect())
        .collect();
    eprintln!("    MySQL 查询: {} 行, {} 列", str_rows.len(), columns.len());
    Ok((columns, str_rows))
}

pub fn write_mysql(remote_name: &str, table: &str, columns: &[String], rows: &[Vec<String>]) -> Result<(), String> {
    if rows.is_empty() { return Ok(()); }
    let mut conn = mysql_connect(remote_name)?;
    for row in rows {
        let vals: Vec<String> = row.iter().map(|v| format!("'{}'", v.replace('\'', "\\'"))).collect();
        let cols = columns.iter().map(|c| format!("`{c}`")).collect::<Vec<_>>().join(",");
        let sql = format!("INSERT INTO `{table}` ({cols}) VALUES ({})", vals.join(","));
        conn.query_drop(&sql).map_err(|e| format!("MySQL 写入失败: {e}"))?;
    }
    eprintln!("    MySQL 写入: {} 行 -> {table}", rows.len());
    Ok(())
}

fn mysql_value_to_string(v: &mysql::Value) -> String {
    match v {
        mysql::Value::NULL => "".to_string(),
        mysql::Value::Bytes(b) => String::from_utf8_lossy(b).to_string(),
        mysql::Value::Int(n) => n.to_string(),
        mysql::Value::UInt(n) => n.to_string(),
        mysql::Value::Float(f) => f.to_string(),
        mysql::Value::Double(d) => d.to_string(),
        mysql::Value::Date(y, m, d, h, min, s, _us) => {
            format!("{y:04}-{m:02}-{d:02} {h:02}:{min:02}:{s:02}")
        }
        mysql::Value::Time(neg, d, h, min, s, _us) => {
            format!("{}{}d {}:{:02}:{:02}", if *neg { "-" } else { "" }, d, h, min, s)
        }
    }
}

fn mysql_connect(remote_name: &str) -> Result<mysql::Conn, String> {
    let store = RemoteStore::load().map_err(|e| format!("加载 remote 配置失败: {e}"))?;
    let cfg = store.get(remote_name).ok_or_else(|| format!("remote '{}' 不存在", remote_name))?;
    let db = cfg.root_path.as_deref().unwrap_or("");
    let pass = cfg.password.as_deref().unwrap_or("");
    let opts = mysql::OptsBuilder::new()
        .ip_or_hostname(Some(&cfg.host))
        .tcp_port(cfg.port)
        .user(Some(&cfg.username))
        .pass(Some(pass))
        .db_name(Some(db));
    mysql::Conn::new(opts).map_err(|e| format!("MySQL 连接失败: {e}"))
}
