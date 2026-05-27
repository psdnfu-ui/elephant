//! elephant-storage — 数据读写层（csv/mysql/sftp）。
//!
//! 所有存储实现 [elephant_interface::storage::DataReader]/[elephant_interface::storage::DataWriter] trait。
//! 通过 [default_io_registry] 获取预配置的 I/O 注册表。
//!
//! 内置模块：
//! - [crypto] — 密码加密
//! - [remote] — 远程连接管理
//! - [remote_io] — SFTP/FTP 传输
//! - [decompress] — 压缩解压

pub mod crypto;
pub mod remote;
pub mod remote_io;
pub mod decompress;
pub mod csv_io;

use elephant_interface::storage::IoRegistry;

/// 获取默认 I/O 注册表。
pub fn default_io_registry() -> IoRegistry {
    let mut r = IoRegistry::new();
    r.register_reader("csv", Box::new(csv_io::CsvReader));
    r.register_writer("csv", Box::new(csv_io::CsvWriter));
    r.register_reader("zip", Box::new(csv_io::ZipReader));
    r
}
