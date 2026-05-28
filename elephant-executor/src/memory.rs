//! 内存预估与并发控制（Arrow 版本）。



/// 根据 RecordBatch schema 预估单行内存占用（字节）。
pub fn estimate_row_bytes(batch: &arrow::record_batch::RecordBatch) -> usize {
    use arrow::datatypes::DataType;
    let mut bytes: usize = 0;
    for field in batch.schema().fields() {
        bytes += match field.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 => 64,
            DataType::Int8 | DataType::UInt8 => 1,
            DataType::Int16 | DataType::UInt16 => 2,
            DataType::Int32 | DataType::UInt32 => 4,
            DataType::Int64 | DataType::UInt64 => 8,
            DataType::Float32 => 4,
            DataType::Float64 => 8,
            DataType::Date32 => 4,
            DataType::Timestamp(_, _) => 8,
            _ => 16,
        };
    }
    bytes
}

/// 获取系统总内存（字节）。
pub fn get_system_memory_bytes() -> u64 {
    std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("MemTotal:"))
                .and_then(|l| {
                    l.split_whitespace().nth(1).and_then(|v| v.parse::<u64>().ok())
                })
        })
        .map(|kb| kb * 1024)
        .unwrap_or(8 * 1024 * 1024 * 1024)
}

/// 安全并发分片数。
pub fn safe_concurrent_shards(per_shard_rows: usize, row_bytes: usize) -> usize {
    let total_mem = get_system_memory_bytes();
    let per_shard_mem = per_shard_rows as u64 * row_bytes as u64;
    if per_shard_mem == 0 { return 1; }
    let max_by_mem = (total_mem * 6 / 10 / per_shard_mem) as usize;
    max_by_mem.max(1).min(1024)
}
