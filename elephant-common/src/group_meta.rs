//! group_by 输出元数据（供 write 二次 key merge）。

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AggMeta {
    pub column: String,
    pub function: String,
    pub alias: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupMeta {
    pub group_columns: Vec<String>,
    pub aggregations: Vec<AggMeta>,
}
