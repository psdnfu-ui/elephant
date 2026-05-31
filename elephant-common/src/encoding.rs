//! BOM 检测 + 编码转换工具。
//!
//! 支持检测并转换为 UTF-8：
//!   - UTF-8 with BOM    (EF BB BF)
//!   - UTF-16 LE with BOM (FF FE)
//!   - UTF-16 BE with BOM (FE FF)
//!   - UTF-8 without BOM  (直通)
//!   - ASCII / Latin-1    (逐字节转换，非 ASCII 替换为 �)

use crate::error::PipelineError;

/// 编码检测 + 转换为 UTF-8 String。
/// 输入为原始文件字节，输出为去除 BOM 的纯净 UTF-8 字符串。
pub fn to_utf8(bytes: &[u8]) -> Result<String, PipelineError> {
    if bytes.is_empty() {
        return Ok(String::new());
    }

    match &bytes[..3.min(bytes.len())] {
        // UTF-8 BOM: EF BB BF
        [0xEF, 0xBB, 0xBF] => {
            String::from_utf8(bytes[3..].to_vec())
                .map_err(|e| PipelineError::Config(format!("UTF-8 编码无效: {e}")))
        }
        // UTF-16 LE BOM: FF FE
        [0xFF, 0xFE, _] => {
            convert_utf16le_to_utf8(&bytes[2..])
        }
        // UTF-16 BE BOM: FE FF
        [0xFE, 0xFF, _] => {
            convert_utf16be_to_utf8(&bytes[2..])
        }
        _ => {
            // 无 BOM，尝试按 UTF-8 解析；失败则 fallback 为 Latin-1
            match String::from_utf8(bytes.to_vec()) {
                Ok(s) => Ok(s),
                Err(_) => {
                    // 逐字节转为 char（Latin-1 / Windows-1252 兼容）
                    Ok(bytes.iter().map(|&b| b as char).collect())
                }
            }
        }
    }
}

fn convert_utf16le_to_utf8(bytes: &[u8]) -> Result<String, PipelineError> {
    let mut result = String::with_capacity(bytes.len());
    let mut i = 0;
    while i + 1 < bytes.len() {
        let code = u16::from_le_bytes([bytes[i], bytes[i + 1]]) as u32;
        i += 2;
        // 处理代理对 (surrogate pairs)
        if (0xD800..=0xDBFF).contains(&code) && i + 1 < bytes.len() {
            let low = u16::from_le_bytes([bytes[i], bytes[i + 1]]) as u32;
            i += 2;
            if (0xDC00..=0xDFFF).contains(&low) {
                let cp = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                result.push(char::from_u32(cp).unwrap_or('\u{FFFD}'));
                continue;
            }
        }
        result.push(char::from_u32(code).unwrap_or('\u{FFFD}'));
    }
    Ok(result)
}

fn convert_utf16be_to_utf8(bytes: &[u8]) -> Result<String, PipelineError> {
    let mut result = String::with_capacity(bytes.len());
    let mut i = 0;
    while i + 1 < bytes.len() {
        let code = u16::from_be_bytes([bytes[i], bytes[i + 1]]) as u32;
        i += 2;
        if (0xD800..=0xDBFF).contains(&code) && i + 1 < bytes.len() {
            let low = u16::from_be_bytes([bytes[i], bytes[i + 1]]) as u32;
            i += 2;
            if (0xDC00..=0xDFFF).contains(&low) {
                let cp = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                result.push(char::from_u32(cp).unwrap_or('\u{FFFD}'));
                continue;
            }
        }
        result.push(char::from_u32(code).unwrap_or('\u{FFFD}'));
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_utf8_no_bom() {
        assert_eq!(to_utf8(b"hello").unwrap(), "hello");
    }

    #[test]
    fn test_utf8_bom() {
        let input = [0xEF, 0xBB, 0xBF, 0x68, 0x65, 0x6C, 0x6C, 0x6F];
        assert_eq!(to_utf8(&input).unwrap(), "hello");
    }

    #[test]
    fn test_utf16le_bom() {
        let input = [0xFF, 0xFE, 0x68, 0x00, 0x65, 0x00, 0x6C, 0x00, 0x6C, 0x00, 0x6F, 0x00];
        assert_eq!(to_utf8(&input).unwrap(), "hello");
    }

    #[test]
    fn test_utf16be_bom() {
        let input = [0xFE, 0xFF, 0x00, 0x68, 0x00, 0x65, 0x00, 0x6C, 0x00, 0x6C, 0x00, 0x6F];
        assert_eq!(to_utf8(&input).unwrap(), "hello");
    }

    #[test]
    fn test_latin1_fallback() {
        assert_eq!(to_utf8(&[0xE9, 0xE0, 0xFC]).unwrap(), "éàü");
    }
}
