//! RPP canonical JSON `C(x)` parser, serializer, and ordered `[[key,value],...]`
//! header validation (`protocol.md` §§1–3).

use crate::sha256::sha256;
use crate::wire::{MAX_CONTROL_FRAME_BYTES, MAX_HEADERS, MAX_SERIALIZED_HEADERS};
use std::collections::HashSet;
use std::io;

pub const MAX_JSON_DEPTH: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Str(String),
    Arr(Vec<Value>),
    Obj(Vec<(String, Value)>),
}

impl Value {
    pub fn str(s: impl Into<String>) -> Self {
        Self::Str(s.into())
    }

    pub fn obj(pairs: impl Into<Vec<(String, Value)>>) -> Self {
        Self::Obj(pairs.into())
    }

    pub fn get(&self, key: &str) -> Option<&Value> {
        let Self::Obj(pairs) = self else {
            return None;
        };
        pairs.iter().find_map(|(k, v)| (k == key).then_some(v))
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(n) if *n >= 0 => Some(*n),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        self.as_i64().and_then(|n| u64::try_from(n).ok())
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    pub fn as_arr(&self) -> Option<&[Value]> {
        match self {
            Self::Arr(items) => Some(items.as_slice()),
            _ => None,
        }
    }

    pub fn as_obj(&self) -> Option<&[(String, Value)]> {
        match self {
            Self::Obj(pairs) => Some(pairs.as_slice()),
            _ => None,
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Return a shallow copy of a top-level JSON object omitting `excluded` keys.
    pub fn without_keys(&self, excluded: &[&str]) -> io::Result<Value> {
        let Self::Obj(pairs) = self else {
            return Err(invalid_data("expected JSON object"));
        };
        let filtered = pairs
            .iter()
            .filter(|(k, _)| !excluded.contains(&k.as_str()))
            .cloned()
            .collect();
        Ok(Self::Obj(filtered))
    }
}

fn invalid_data(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

/// Parse an RPP control frame line (without trailing LF/CRLF), enforcing
/// `<= 524,288` bytes and requiring a top-level JSON object (`protocol.md` §1).
pub fn parse_control_frame(line: &str) -> io::Result<Value> {
    if line.len() > MAX_CONTROL_FRAME_BYTES {
        return Err(invalid_data(format!(
            "control frame length {} exceeds {MAX_CONTROL_FRAME_BYTES}",
            line.len()
        )));
    }
    let val = parse_json_value(line)?;
    if !matches!(val, Value::Obj(_)) {
        return Err(invalid_data("control frame must be a JSON object"));
    }
    Ok(val)
}

/// Parse any RPP JSON value enforcing duplicate-key rejection, max nesting depth 64,
/// paired UTF-16 surrogates, and exact nonnegative `i64` integers (`0..=i64::MAX`).
pub fn parse_json_value(text: &str) -> io::Result<Value> {
    let mut parser = Parser {
        s: text,
        b: text.as_bytes(),
        pos: 0,
        depth: 0,
    };
    parser.skip_ws();
    let val = parser.parse_value()?;
    parser.skip_ws();
    if parser.pos != parser.b.len() {
        return Err(invalid_data(format!(
            "trailing JSON bytes at offset {}",
            parser.pos
        )));
    }
    Ok(val)
}

struct Parser<'a> {
    s: &'a str,
    b: &'a [u8],
    pos: usize,
    depth: usize,
}

impl Parser<'_> {
    fn skip_ws(&mut self) {
        while matches!(self.b.get(self.pos), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.pos += 1;
        }
    }

    fn enter_container(&mut self) -> io::Result<()> {
        if self.depth == MAX_JSON_DEPTH {
            return Err(invalid_data(format!(
                "JSON nesting exceeds {MAX_JSON_DEPTH} levels at offset {}",
                self.pos
            )));
        }
        self.depth += 1;
        Ok(())
    }

    fn parse_value(&mut self) -> io::Result<Value> {
        match self.b.get(self.pos) {
            Some(b'"') => self.parse_string().map(Value::Str),
            Some(b'{') => {
                self.enter_container()?;
                let res = self.parse_object();
                self.depth -= 1;
                res
            }
            Some(b'[') => {
                self.enter_container()?;
                let res = self.parse_array();
                self.depth -= 1;
                res
            }
            Some(b't') if self.b[self.pos..].starts_with(b"true") => {
                self.pos += 4;
                Ok(Value::Bool(true))
            }
            Some(b'f') if self.b[self.pos..].starts_with(b"false") => {
                self.pos += 5;
                Ok(Value::Bool(false))
            }
            Some(b'n') if self.b[self.pos..].starts_with(b"null") => {
                self.pos += 4;
                Ok(Value::Null)
            }
            Some(b'0'..=b'9') => self.parse_nonneg_int().map(Value::Int),
            Some(b'-') => Err(invalid_data(format!(
                "negative numbers forbidden in RPP JSON at offset {}",
                self.pos
            ))),
            Some(&byte) => Err(invalid_data(format!(
                "unexpected byte {byte:#x} at offset {}",
                self.pos
            ))),
            None => Err(invalid_data("unexpected end of JSON input")),
        }
    }

    fn parse_nonneg_int(&mut self) -> io::Result<i64> {
        let start = self.pos;
        if self.b[self.pos] == b'0' {
            self.pos += 1;
            if matches!(self.b.get(self.pos), Some(b'0'..=b'9')) {
                return Err(invalid_data("leading zero in JSON integer"));
            }
        } else {
            self.pos += 1;
            while matches!(self.b.get(self.pos), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.b.get(self.pos), Some(b'.' | b'e' | b'E')) {
            return Err(invalid_data(format!(
                "floating-point numbers forbidden in RPP JSON at offset {start}"
            )));
        }
        self.s[start..self.pos]
            .parse::<i64>()
            .map_err(|_| invalid_data(format!("integer exceeds i64::MAX at offset {start}")))
    }

    fn parse_string(&mut self) -> io::Result<String> {
        self.pos += 1; // skip opening '"'
        let mut out = String::new();
        let mut chunk_start = self.pos;
        while let Some(&byte) = self.b.get(self.pos) {
            match byte {
                b'"' => {
                    out.push_str(&self.s[chunk_start..self.pos]);
                    self.pos += 1;
                    return Ok(out);
                }
                b'\\' => {
                    out.push_str(&self.s[chunk_start..self.pos]);
                    self.pos += 1;
                    let esc = *self
                        .b
                        .get(self.pos)
                        .ok_or_else(|| invalid_data("unterminated string escape"))?;
                    self.pos += 1;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let hi = self.parse_hex4()?;
                            let scalar = if (0xd800..=0xdbff).contains(&hi) {
                                if self.b.get(self.pos..self.pos + 2) != Some(b"\\u") {
                                    return Err(invalid_data("unpaired high UTF-16 surrogate"));
                                }
                                self.pos += 2;
                                let lo = self.parse_hex4()?;
                                if !(0xdc00..=0xdfff).contains(&lo) {
                                    return Err(invalid_data("invalid low UTF-16 surrogate"));
                                }
                                0x1_0000
                                    + (((u32::from(hi) - 0xd800) << 10) | (u32::from(lo) - 0xdc00))
                            } else if (0xdc00..=0xdfff).contains(&hi) {
                                return Err(invalid_data("lone low UTF-16 surrogate"));
                            } else {
                                u32::from(hi)
                            };
                            let ch = char::from_u32(scalar)
                                .ok_or_else(|| invalid_data("invalid Unicode scalar"))?;
                            out.push(ch);
                        }
                        _ => {
                            return Err(invalid_data(format!(
                                "invalid string escape \\{}",
                                esc as char
                            )));
                        }
                    }
                    chunk_start = self.pos;
                }
                0x00..=0x1f => {
                    return Err(invalid_data(format!(
                        "unescaped control byte {byte:#x} in JSON string"
                    )));
                }
                _ => {
                    let ch = self.s[self.pos..]
                        .chars()
                        .next()
                        .ok_or_else(|| invalid_data("malformed UTF-8"))?;
                    self.pos += ch.len_utf8();
                }
            }
        }
        Err(invalid_data("unterminated JSON string"))
    }

    fn parse_hex4(&mut self) -> io::Result<u16> {
        let slice = self
            .s
            .get(self.pos..self.pos + 4)
            .ok_or_else(|| invalid_data("truncated \\uXXXX escape"))?;
        if !slice.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(invalid_data(format!("invalid hex escape \\u{slice}")));
        }
        self.pos += 4;
        u16::from_str_radix(slice, 16).map_err(|e| invalid_data(e.to_string()))
    }

    fn parse_array(&mut self) -> io::Result<Value> {
        self.pos += 1;
        self.skip_ws();
        let mut items = Vec::new();
        if self.b.get(self.pos) == Some(&b']') {
            self.pos += 1;
            return Ok(Value::Arr(items));
        }
        loop {
            items.push(self.parse_value()?);
            self.skip_ws();
            match self.b.get(self.pos) {
                Some(b',') => {
                    self.pos += 1;
                    self.skip_ws();
                }
                Some(b']') => {
                    self.pos += 1;
                    return Ok(Value::Arr(items));
                }
                _ => {
                    return Err(invalid_data(format!(
                        "expected ',' or ']' at offset {}",
                        self.pos
                    )));
                }
            }
        }
    }

    fn parse_object(&mut self) -> io::Result<Value> {
        self.pos += 1;
        self.skip_ws();
        let mut pairs: Vec<(String, Value)> = Vec::new();
        let mut seen: Option<HashSet<String>> = None;
        if self.b.get(self.pos) == Some(&b'}') {
            self.pos += 1;
            return Ok(Value::Obj(pairs));
        }
        loop {
            if self.b.get(self.pos) != Some(&b'"') {
                return Err(invalid_data(format!(
                    "expected object string key at offset {}",
                    self.pos
                )));
            }
            let key = self.parse_string()?;
            let duplicate = if let Some(set) = &mut seen {
                !set.insert(key.clone())
            } else if pairs.len() >= 16 {
                let mut set: HashSet<String> = pairs.iter().map(|(k, _)| k.clone()).collect();
                let inserted = set.insert(key.clone());
                seen = Some(set);
                !inserted
            } else {
                pairs.iter().any(|(k, _)| k == &key)
            };
            if duplicate {
                return Err(invalid_data(format!("duplicate object key {key:?}")));
            }
            self.skip_ws();
            if self.b.get(self.pos) != Some(&b':') {
                return Err(invalid_data(format!(
                    "expected ':' after key at offset {}",
                    self.pos
                )));
            }
            self.pos += 1;
            self.skip_ws();
            let val = self.parse_value()?;
            pairs.push((key, val));
            self.skip_ws();
            match self.b.get(self.pos) {
                Some(b',') => {
                    self.pos += 1;
                    self.skip_ws();
                }
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(Value::Obj(pairs));
                }
                _ => {
                    return Err(invalid_data(format!(
                        "expected ',' or '}}' at offset {}",
                        self.pos
                    )));
                }
            }
        }
    }
}

/// Write a string in canonical RPP escaping (`protocol.md` §2):
/// `\"`, `\\`, `\n`, `\r`, `\t`, other `0x00..=0x1f` (incl. `0x08`, `0x0c`) as
/// lowercase `\u00xx`, and `/`, `0x7f`, and all `>= U+0020` as raw UTF-8.
pub fn write_canon_str(out: &mut Vec<u8>, s: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'"');
    let mut utf8_buf = [0u8; 4];
    for ch in s.chars() {
        match ch {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            c if (c as u32) < 0x20 => {
                let b = c as u8;
                out.extend_from_slice(&[
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX[(b >> 4) as usize],
                    HEX[(b & 0x0f) as usize],
                ]);
            }
            c => {
                out.extend_from_slice(c.encode_utf8(&mut utf8_buf).as_bytes());
            }
        }
    }
    out.push(b'"');
}

/// Serialize `val` into RPP canonical JSON `C(x)` UTF-8 bytes (`protocol.md` §2).
pub fn canon_bytes(val: &Value) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    write_canon_value(&mut out, val)?;
    Ok(out)
}

pub fn canon_string(val: &Value) -> io::Result<String> {
    let bytes = canon_bytes(val)?;
    String::from_utf8(bytes).map_err(|e| invalid_data(e.to_string()))
}

fn write_canon_value(out: &mut Vec<u8>, val: &Value) -> io::Result<()> {
    match val {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(true) => out.extend_from_slice(b"true"),
        Value::Bool(false) => out.extend_from_slice(b"false"),
        Value::Int(n) => {
            if *n < 0 {
                return Err(invalid_data(format!(
                    "negative integer {n} forbidden in C(x)"
                )));
            }
            out.extend_from_slice(n.to_string().as_bytes());
        }
        Value::Str(s) => write_canon_str(out, s),
        Value::Arr(items) => {
            out.push(b'[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                write_canon_value(out, item)?;
            }
            out.push(b']');
        }
        Value::Obj(pairs) => {
            let mut sorted: Vec<(&str, &Value)> =
                pairs.iter().map(|(k, v)| (k.as_str(), v)).collect();
            sorted.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
            for win in sorted.windows(2) {
                if win[0].0 == win[1].0 {
                    return Err(invalid_data(format!(
                        "duplicate key {:?} in canonical object",
                        win[0].0
                    )));
                }
            }
            out.push(b'{');
            for (idx, (k, v)) in sorted.into_iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                write_canon_str(out, k);
                out.push(b':');
                write_canon_value(out, v)?;
            }
            out.push(b'}');
        }
    }
    Ok(())
}

pub fn headers_to_value(headers: &[(String, String)]) -> Value {
    Value::Arr(
        headers
            .iter()
            .map(|(k, v)| Value::Arr(vec![Value::Str(k.clone()), Value::Str(v.clone())]))
            .collect(),
    )
}

/// Validate `headers` (`<= 32` `[key, value]` pairs, `C(headers) <= 131,072` bytes)
/// and return `C([[key,value],...])` in insertion order (`protocol.md` §3).
pub fn validate_headers_canon(headers: &[(String, String)]) -> io::Result<Vec<u8>> {
    if headers.len() > MAX_HEADERS {
        return Err(invalid_data(format!(
            "headers count {} exceeds {MAX_HEADERS}",
            headers.len()
        )));
    }
    let canon = canon_bytes(&headers_to_value(headers))?;
    if canon.len() > MAX_SERIALIZED_HEADERS {
        return Err(invalid_data(format!(
            "canonical headers length {} exceeds {MAX_SERIALIZED_HEADERS}",
            canon.len()
        )));
    }
    Ok(canon)
}

/// Parse an optional `headers` field from a JSON frame (`None` -> empty,
/// `Some(Arr)` -> ordered `[key, value]` string pairs, rejecting `null` or objects).
pub fn parse_headers_value(val: Option<&Value>) -> io::Result<Vec<(String, String)>> {
    let Some(v) = val else {
        return Ok(Vec::new());
    };
    let Value::Arr(items) = v else {
        return Err(invalid_data(
            "headers must be an array of [key, value] pairs",
        ));
    };
    if items.len() > MAX_HEADERS {
        return Err(invalid_data(format!(
            "headers count {} exceeds {MAX_HEADERS}",
            items.len()
        )));
    }
    let mut pairs = Vec::with_capacity(items.len());
    for item in items {
        let Value::Arr(pair) = item else {
            return Err(invalid_data("header entry must be a [key, value] array"));
        };
        if pair.len() != 2 {
            return Err(invalid_data("header entry must have exactly 2 elements"));
        }
        let (Some(k), Some(v)) = (pair[0].as_str(), pair[1].as_str()) else {
            return Err(invalid_data("header key and value must be strings"));
        };
        pairs.push((k.to_string(), v.to_string()));
    }
    validate_headers_canon(&pairs)?;
    Ok(pairs)
}

/// Compute `H(C([[key,value],...]))` (`[]` when empty, `protocol.md` §3).
pub fn headers_sha256(headers: &[(String, String)]) -> io::Result<[u8; 32]> {
    let canon = validate_headers_canon(headers)?;
    Ok(sha256(&canon))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sha256::hex_encode;

    #[test]
    fn canon_escaping_sorting_and_strict_rejections() {
        let v = Value::obj(vec![
            ("b".into(), Value::Int(9_223_372_036_854_775_807)),
            (
                "a".into(),
                Value::str("quote\"slash/bs\\lf\ncr\rtab\tbell\x07bs\x08ff\x0cdel\x7fcafé"),
            ),
        ]);
        let bytes = canon_bytes(&v).unwrap();
        assert_eq!(
            std::str::from_utf8(&bytes).unwrap(),
            "{\"a\":\"quote\\\"slash/bs\\\\lf\\ncr\\rtab\\tbell\\u0007bs\\u0008ff\\u000cdel\x7fcafé\",\"b\":9223372036854775807}"
        );

        // Reject negative Int in serializer and parser (including -0).
        assert!(canon_bytes(&Value::Int(-1)).is_err());
        assert!(parse_json_value("-1").is_err());
        assert!(parse_json_value("-0").is_err());

        // Reject floats, leading zeros, i64 overflow, duplicate keys, unpaired surrogates, raw C0.
        assert!(parse_json_value("1.5").is_err());
        assert!(parse_json_value("1e3").is_err());
        assert!(parse_json_value("01").is_err());
        assert!(parse_json_value("9223372036854775808").is_err());
        assert!(parse_json_value(r#"{"x":1,"x":2}"#).is_err());
        assert!(parse_json_value(r#""\ud800""#).is_err());
        assert!(parse_json_value(r#""\udc00""#).is_err());
        assert!(parse_json_value(r#""\ud83d\u0041""#).is_err());
        assert!(parse_json_value("\"raw\x01\"").is_err());

        // Valid surrogate pair decodes cleanly.
        assert_eq!(
            parse_json_value(r#""\ud83d\ude80""#).unwrap(),
            Value::str("🚀")
        );

        // Exactly 64 nested arrays accepted; 65 rejected.
        let ok64 = format!("{}0{}", "[".repeat(64), "]".repeat(64));
        assert!(parse_json_value(&ok64).is_ok());
        let bad65 = format!("{}0{}", "[".repeat(65), "]".repeat(65));
        assert!(parse_json_value(&bad65).is_err());
    }

    #[test]
    fn ordered_array_headers_allow_duplicates_and_enforce_caps() {
        assert_eq!(
            hex_encode(&headers_sha256(&[]).unwrap()),
            hex_encode(&sha256(b"[]"))
        );
        let parsed = parse_headers_value(Some(
            &parse_json_value(r#"[["k","v1"],["k","v2"]]"#).unwrap(),
        ))
        .unwrap();
        assert_eq!(
            parsed,
            vec![("k".into(), "v1".into()), ("k".into(), "v2".into())]
        );
        assert!(parse_headers_value(Some(&Value::Null)).is_err());
        assert!(parse_headers_value(Some(&parse_json_value(r#"{"k":"v"}"#).unwrap())).is_err());

        let too_many: Vec<(String, String)> = (0..33)
            .map(|i| (format!("k{i}"), "v".to_string()))
            .collect();
        assert!(headers_sha256(&too_many).is_err());

        let huge_val = "x".repeat(MAX_SERIALIZED_HEADERS);
        assert!(headers_sha256(&[("k".into(), huge_val)]).is_err());
    }
}
