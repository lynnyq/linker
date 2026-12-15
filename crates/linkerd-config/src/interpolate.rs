/// 环境变量插值
///
/// 将字符串中的 `${VAR_NAME}` 替换为对应环境变量的值。
/// 未找到对应环境变量时保持原样不替换。
pub fn interpolate(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut i = 0;

    while i < bytes.len() {
        if i + 1 < bytes.len() && bytes[i] == b'$' && bytes[i + 1] == b'{' {
            // 找到 ${ 开始
            let start = i + 2;
            let mut end = start;
            while end < bytes.len() && bytes[end] != b'}' {
                end += 1;
            }
            if end < bytes.len() {
                let var_name = &input[start..end];
                if let Ok(val) = std::env::var(var_name) {
                    result.push_str(&val);
                } else {
                    // 环境变量不存在，保留原样
                    result.push_str(&input[i..=end]);
                }
                i = end + 1;
                continue;
            }
        }
        result.push(bytes[i] as char);
        i += 1;
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rust 1.100+: std::env::set_var 是 unsafe，因为多线程环境变量不可靠
    // 我们在单线程测试中安全使用
    unsafe fn set_env(key: &str, val: &str) {
        std::env::set_var(key, val);
    }

    #[test]
    fn test_interpolate_found() {
        unsafe {
            set_env("TEST_VAR", "hello");
        }
        let result = interpolate("prefix_${TEST_VAR}_suffix");
        assert_eq!(result, "prefix_hello_suffix");
    }

    #[test]
    fn test_interpolate_missing() {
        let result = interpolate("${NONEXISTENT_VAR_XYZ}");
        assert_eq!(result, "${NONEXISTENT_VAR_XYZ}");
    }

    #[test]
    fn test_interpolate_none() {
        let result = interpolate("no vars here");
        assert_eq!(result, "no vars here");
    }

    #[test]
    fn test_interpolate_multiple() {
        unsafe {
            set_env("A", "1");
            set_env("B", "2");
        }
        let result = interpolate("${A}_${B}");
        assert_eq!(result, "1_2");
    }
}
