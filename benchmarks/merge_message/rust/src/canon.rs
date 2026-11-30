//! A hash of a JSON text's value that ignores object key order and
//! formatting, computed by streaming over the text without building it: what
//! the typed variant de-duplicates attribute and source lists on
//! (`combine_unique_dicts`' `json.dumps(sort_keys=True)` signature).
//!
//! Equal values hash equal: object members are combined commutatively,
//! strings are hashed decoded, numbers by value with integers and floats kept
//! apart (as `json.dumps` writes `1` and `1.0` differently). Callers confirm
//! a hash match before treating two values as equal.

const K1: u64 = 0x9E37_79B9_7F4A_7C15;
const K2: u64 = 0xC2B2_AE3D_27D4_EB4F;

#[inline]
fn mix(a: u64, b: u64) -> u64 {
    let m = (a ^ K1) as u128 * (b ^ K2) as u128;
    (m as u64) ^ ((m >> 64) as u64)
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct H(u64, u64);

impl H {
    fn tag(t: u64) -> H {
        H(mix(t, 1), mix(t, 2))
    }
    fn then(self, o: H) -> H {
        H(mix(self.0, o.0), mix(self.1 ^ 0x5555, o.1))
    }
    fn bytes(t: u64, b: &[u8]) -> H {
        let (mut a, mut c) = (mix(t, b.len() as u64), mix(t ^ 7, b.len() as u64));
        for chunk in b.chunks(8) {
            let mut w = [0u8; 8];
            w[..chunk.len()].copy_from_slice(chunk);
            let x = u64::from_le_bytes(w);
            a = mix(a, x);
            c = mix(c ^ 0x1234_5678, x);
        }
        H(a, c)
    }
}

struct P<'a> {
    b: &'a [u8],
    i: usize,
}

impl P<'_> {
    fn ws(&mut self) {
        while self.i < self.b.len() && self.b[self.i].is_ascii_whitespace() {
            self.i += 1;
        }
    }

    /// A string at self.i ('"'): its decoded bytes' hash.
    fn string(&mut self) -> Option<H> {
        let start = self.i;
        self.i += 1;
        let mut escaped = false;
        loop {
            let c = *self.b.get(self.i)?;
            match c {
                b'\\' => {
                    escaped = true;
                    self.i += 2;
                }
                b'"' => break,
                _ => self.i += 1,
            }
        }
        self.i += 1;
        let raw = &self.b[start..self.i];
        Some(if escaped {
            let s: String = serde_json::from_slice(raw).ok()?;
            H::bytes(3, s.as_bytes())
        } else {
            H::bytes(3, &raw[1..raw.len() - 1])
        })
    }

    fn value(&mut self) -> Option<H> {
        self.ws();
        let c = *self.b.get(self.i)?;
        Some(match c {
            b'{' => {
                self.i += 1;
                let mut sum = (0u64, 0u64);
                let mut n = 0u64;
                self.ws();
                if self.b.get(self.i) == Some(&b'}') {
                    self.i += 1;
                } else {
                    loop {
                        self.ws();
                        if self.b.get(self.i) != Some(&b'"') {
                            return None;
                        }
                        let k = self.string()?;
                        self.ws();
                        if self.b.get(self.i) != Some(&b':') {
                            return None;
                        }
                        self.i += 1;
                        let v = self.value()?;
                        let m = k.then(v);
                        sum = (sum.0.wrapping_add(m.0), sum.1.wrapping_add(m.1));
                        n += 1;
                        self.ws();
                        match self.b.get(self.i)? {
                            b',' => self.i += 1,
                            b'}' => {
                                self.i += 1;
                                break;
                            }
                            _ => return None,
                        }
                    }
                }
                H::tag(5).then(H(sum.0, sum.1)).then(H(n, n))
            }
            b'[' => {
                self.i += 1;
                let mut h = H::tag(6);
                self.ws();
                if self.b.get(self.i) == Some(&b']') {
                    self.i += 1;
                } else {
                    loop {
                        h = h.then(self.value()?);
                        self.ws();
                        match self.b.get(self.i)? {
                            b',' => self.i += 1,
                            b']' => {
                                self.i += 1;
                                break;
                            }
                            _ => return None,
                        }
                    }
                }
                h
            }
            b'"' => self.string()?,
            b't' => {
                self.i += 4;
                H::tag(10)
            }
            b'f' => {
                self.i += 5;
                H::tag(11)
            }
            b'n' => {
                self.i += 4;
                H::tag(12)
            }
            _ => {
                let start = self.i;
                while self.i < self.b.len() && matches!(self.b[self.i], b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E') {
                    self.i += 1;
                }
                let t = std::str::from_utf8(&self.b[start..self.i]).ok()?;
                if t.contains(['.', 'e', 'E']) {
                    let f: f64 = t.parse().ok()?;
                    H::tag(20).then(H(f.to_bits(), f.to_bits()))
                } else if let Ok(i) = t.parse::<i64>() {
                    H::tag(21).then(H(i as u64, i as u64))
                } else {
                    // a big integer: by its digits
                    H::bytes(22, t.trim_start_matches('+').as_bytes())
                }
            }
        })
    }
}

/// The canonical hash of a JSON text, or None if it doesn't parse.
pub fn hash(text: &str) -> Option<H> {
    let mut p = P { b: text.as_bytes(), i: 0 };
    let h = p.value()?;
    p.ws();
    (p.i == p.b.len()).then_some(h)
}

#[cfg(test)]
mod tests {
    use super::hash;
    #[test]
    fn order_and_format_insensitive() {
        assert_eq!(hash(r#"{"a":1,"b":[1,2,{"x":"y"}]}"#), hash(r#"{ "b" : [1, 2, {"x": "y"}], "a": 1 }"#));
        assert_eq!(hash(r#""café""#), hash("\"café\""));
        assert_eq!(hash("1.0"), hash("1.00"));
        assert_ne!(hash("1"), hash("1.0"));
        assert_ne!(hash("[1,2]"), hash("[2,1]"));
        assert_ne!(hash(r#"{"a":1}"#), hash(r#"{"a":1,"b":2}"#));
        assert_ne!(hash(r#"{"a":"b"}"#), hash(r#"{"b":"a"}"#));
        assert_ne!(hash("\"1\""), hash("1"));
    }
}
