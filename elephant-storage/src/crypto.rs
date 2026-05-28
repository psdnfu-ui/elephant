//! 密码加密模块（AES-256-GCM）。
//!
//! 密钥持久化于 `~/.elephant/.keyfile`（首次自动生成）。
//! 加密格式：`base64(nonce) : base64(ciphertext)`。
//! ciphertext = AES-256-GCM(nonce, plaintext) → 密文 + 16 字节认证标签。

use aes_gcm::{
    aead::{Aead, OsRng},
    AeadCore, Aes256Gcm, KeyInit,
};
use base64::Engine;
use rand::RngCore;
use std::io::Write;
use std::path::PathBuf;

/// 密钥长度（字节）
const KEY_SIZE: usize = 32;
/// 密钥版本标记（预留未来轮换）
const KEY_VERSION: u8 = 1;

// ── 密钥管理 ──

/// 获取或创建主密钥（32 字节）。
/// 使用 create_new 原子操作避免多线程竞态。
fn get_or_create_key() -> Result<[u8; KEY_SIZE], String> {
    let key_path = keyfile_path();

    // 先尝试直接读取（快速路径）
    if let Ok(data) = std::fs::read(&key_path) {
        return parse_keyfile(&data);
    }

    // 文件不存在，尝试原子创建
    let dir = keyfile_dir();
    std::fs::create_dir_all(&dir)
        .map_err(|e| format!("创建密钥目录失败: {e}"))?;

    let mut key = [0u8; KEY_SIZE];
    OsRng.fill_bytes(&mut key);

    let mut buf = Vec::with_capacity(KEY_SIZE + 1);
    buf.push(KEY_VERSION);
    buf.extend_from_slice(&key);

    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&key_path)
    {
        Ok(mut file) => {
            // 我们是创建者
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                file.set_permissions(std::fs::Permissions::from_mode(0o600)).ok();
            }
            file.write_all(&buf)
                .map_err(|e| format!("写入密钥文件失败: {e}"))?;
            eprintln!("    🔑 已生成新密钥: {}", key_path.display());
            Ok(key)
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            // 其他线程先创建了，读取它
            let data = std::fs::read(&key_path)
                .map_err(|e| format!("读取密钥文件失败: {e}"))?;
            parse_keyfile(&data)
        }
        Err(e) => Err(format!("创建密钥文件失败: {e}")),
    }
}

fn parse_keyfile(data: &[u8]) -> Result<[u8; KEY_SIZE], String> {
    if data.len() < KEY_SIZE + 1 {
        return Err("密钥文件损坏".into());
    }
    let ver = data[0];
    if ver != KEY_VERSION {
        return Err(format!("密钥版本不匹配: 文件={ver}, 程序={KEY_VERSION}"));
    }
    let mut key = [0u8; KEY_SIZE];
    key.copy_from_slice(&data[1..KEY_SIZE + 1]);
    Ok(key)
}

fn keyfile_path() -> PathBuf {
    keyfile_dir().join(".keyfile")
}

fn keyfile_dir() -> PathBuf {
    dirs_fallback().join(".elephant")
}

fn dirs_fallback() -> PathBuf {
    std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("."))
}

// ── 加密 / 解密 ──

/// 加密明文密码，返回 base64 编码的 "nonce:ciphertext" 字符串。
pub fn encrypt_password(plain: &str) -> Result<String, String> {
    let key = get_or_create_key()?;
    let cipher = Aes256Gcm::new_from_slice(&key)
        .map_err(|_| "AES 密钥初始化失败".to_string())?;

    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
    let ciphertext = cipher
        .encrypt(&nonce, plain.as_bytes())
        .map_err(|e| format!("加密失败: {e}"))?;

    let b64 = base64::engine::general_purpose::STANDARD;
    let nonce_b64 = b64.encode(nonce);
    let ct_b64 = b64.encode(&ciphertext);
    Ok(format!("{nonce_b64}:{ct_b64}"))
}

/// 解密密文，返回原始密码。
pub fn decrypt_password(encrypted: &str) -> Result<String, String> {
    let key = get_or_create_key()?;
    let cipher = Aes256Gcm::new_from_slice(&key)
        .map_err(|_| "AES 密钥初始化失败".to_string())?;

    // 解析 "nonce:ciphertext"
    let (nonce_b64, ct_b64) = encrypted
        .split_once(':')
        .ok_or_else(|| "加密数据格式错误: 缺少分隔符 ':'".to_string())?;

    let b64 = base64::engine::general_purpose::STANDARD;
    let nonce = b64
        .decode(nonce_b64)
        .map_err(|e| format!("nonce base64 解码失败: {e}"))?;
    let ciphertext = b64
        .decode(ct_b64)
        .map_err(|e| format!("密文 base64 解码失败: {e}"))?;

    let nonce = aes_gcm::Nonce::from_slice(&nonce);
    let plain = cipher
        .decrypt(nonce, ciphertext.as_ref())
        .map_err(|e| format!("解密失败（密钥可能不匹配）: {e}"))?;

    String::from_utf8(plain).map_err(|e| format!("UTF-8 解码失败: {e}"))
}

// ── 测试 ──

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let plain = "my-secret-p@ssw0rd!";
        let enc = encrypt_password(plain).expect("加密失败");
        assert!(!enc.contains(plain), "密文不应包含明文");
        assert!(enc.contains(':'), "密文应包含分隔符");
        let dec = decrypt_password(&enc).expect("解密失败");
        assert_eq!(dec, plain);
    }

    #[test]
    fn empty_password() {
        let enc = encrypt_password("").expect("加密空密码失败");
        let dec = decrypt_password(&enc).expect("解密失败");
        assert_eq!(dec, "");
    }

    #[test]
    fn special_chars() {
        let plain = "密码🔑!@#$%^&*()\n\t\\";
        let enc = encrypt_password(plain).expect("加密失败");
        let dec = decrypt_password(&enc).expect("解密失败");
        assert_eq!(dec, plain);
    }
}
