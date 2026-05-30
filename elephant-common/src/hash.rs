//! 统一的 Arrow 数组值 hash（含 NaN / -0.0 归一化）。

use std::hash::{Hash, Hasher};

use arrow::array::*;

/// Hash 单个数组值 — 修复浮点数 hash 稳定性。
pub fn hash_array_value<H: Hasher>(arr: &dyn arrow::array::Array, idx: usize, hasher: &mut H) {
    if arr.is_null(idx) {
        return;
    }

    if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        a.value(idx).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() {
        (a.value(idx) as i64).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<Int16Array>() {
        (a.value(idx) as i64).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<Int8Array>() {
        (a.value(idx) as i64).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<UInt64Array>() {
        a.value(idx).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<UInt32Array>() {
        (a.value(idx) as u64).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<UInt16Array>() {
        (a.value(idx) as u64).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<UInt8Array>() {
        (a.value(idx) as u64).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
        let v = a.value(idx);
        if v.is_nan() || v == 0.0 {
            0u64.hash(hasher);
        } else {
            v.to_bits().hash(hasher);
        }
    } else if let Some(a) = arr.as_any().downcast_ref::<Float32Array>() {
        let v = a.value(idx);
        if v.is_nan() || v == 0.0 {
            0u32.hash(hasher);
        } else {
            v.to_bits().hash(hasher);
        }
    } else if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
        a.value(idx).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<LargeStringArray>() {
        a.value(idx).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<BooleanArray>() {
        a.value(idx).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<Date32Array>() {
        a.value(idx).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<Date64Array>() {
        a.value(idx).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<TimestampMillisecondArray>() {
        a.value(idx).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        a.value(idx).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<TimestampNanosecondArray>() {
        a.value(idx).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<Decimal128Array>() {
        a.value(idx).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<Decimal256Array>() {
        a.value(idx).hash(hasher);
    }
}
