//! Who may open an ingest connection: a source-CIDR allowlist and an optional shared
//! secret. The senders (`mod_audio_stream` / `mod_audio_fork`) take only a URL, so the
//! secret can ride in the query string (`/audio?token=...`) as well as in a header.
//!
//! This is a gate on the listener, not encryption: the hop is cleartext `ws://` (see
//! ARCHITECTURE.md, "Access control"), so a token sent over an untrusted network can be read
//! off the wire.

use std::net::IpAddr;

use anyhow::{bail, Context, Result};

/// One `addr/prefix` entry of the allowlist (a bare address means a single host).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cidr {
    net: IpAddr,
    prefix: u8,
}

impl Cidr {
    pub fn parse(s: &str) -> Result<Self> {
        let s = s.trim();
        let (addr, prefix) = match s.split_once('/') {
            Some((a, p)) => (a, Some(p)),
            None => (s, None),
        };
        let net: IpAddr = addr
            .parse()
            .with_context(|| format!("{s:?} is not an IP address or CIDR"))?;
        let max = if net.is_ipv4() { 32 } else { 128 };
        let prefix = match prefix {
            Some(p) => p
                .parse::<u8>()
                .ok()
                .filter(|p| *p <= max)
                .with_context(|| format!("{s:?}: prefix length must be 0..={max}"))?,
            None => max,
        };
        Ok(Self { net, prefix })
    }

    pub fn contains(&self, ip: IpAddr) -> bool {
        // An IPv4 peer on a dual-stack socket shows up as ::ffff:a.b.c.d, so it is
        // canonicalised to v4 for v4 rules. A v6 rule is matched against the mapped form,
        // so `::ffff:10.0.0.0/104` and `::/0` still cover v4 peers.
        match (self.net, ip.to_canonical()) {
            (IpAddr::V4(n), IpAddr::V4(i)) => prefix_eq(&n.octets(), &i.octets(), self.prefix),
            (IpAddr::V6(n), IpAddr::V4(i)) => {
                prefix_eq(&n.octets(), &i.to_ipv6_mapped().octets(), self.prefix)
            }
            (IpAddr::V6(n), IpAddr::V6(i)) => prefix_eq(&n.octets(), &i.octets(), self.prefix),
            (IpAddr::V4(_), IpAddr::V6(_)) => false,
        }
    }
}

fn prefix_eq(a: &[u8], b: &[u8], bits: u8) -> bool {
    let (full, rem) = ((bits / 8) as usize, bits % 8);
    if a[..full] != b[..full] {
        return false;
    }
    rem == 0 || (a[full] ^ b[full]) >> (8 - rem) == 0
}

/// True when `ip` is allowed. An empty allowlist allows everyone.
pub fn ip_allowed(allow: &[Cidr], ip: IpAddr) -> bool {
    allow.is_empty() || allow.iter().any(|c| c.contains(ip))
}

pub fn parse_cidrs(entries: &[String]) -> Result<Vec<Cidr>> {
    entries
        .iter()
        .map(|e| {
            if e.trim().is_empty() {
                bail!("[server].allow_cidrs has an empty entry");
            }
            Cidr::parse(e)
        })
        .collect()
}

/// Constant-time equality of a presented secret against the `expected` one. The loop always
/// runs over `expected.len()` bytes and folds a length mismatch into the result, so neither
/// the position of the first differing byte nor the presented length changes how much work
/// is done. Only the expected length, which is fixed per process, shapes the timing.
pub fn ct_eq(presented: &[u8], expected: &[u8]) -> bool {
    let mut diff = (presented.len() != expected.len()) as u8;
    for (i, e) in expected.iter().enumerate() {
        diff |= e ^ presented.get(i).copied().unwrap_or(0);
    }
    std::hint::black_box(diff) == 0
}

/// Whether the request carries `expected`: `?token=` in the query, `Authorization: Bearer
/// <t>`, or `X-Demarc-Token: <t>`. Every presented candidate is compared in constant time.
/// The presented values are never returned or logged.
pub fn token_matches(
    expected: &str,
    query: Option<&str>,
    authorization: Option<&str>,
    x_token: Option<&str>,
) -> bool {
    let expected = expected.as_bytes();
    let mut ok = false;
    if let Some(q) = query {
        for v in q.split('&').filter_map(|p| p.strip_prefix("token=")) {
            ok |= ct_eq(&percent_decode(v), expected);
        }
    }
    if let Some(v) = authorization {
        let v = v.trim();
        if v.len() > 7 && v.is_char_boundary(7) && v[..7].eq_ignore_ascii_case("bearer ") {
            ok |= ct_eq(v[7..].trim().as_bytes(), expected);
        }
    }
    if let Some(v) = x_token {
        ok |= ct_eq(v.trim().as_bytes(), expected);
    }
    ok
}

fn percent_decode(s: &str) -> Vec<u8> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            if let Some(v) = s
                .get(i + 1..i + 3)
                .and_then(|h| u8::from_str_radix(h, 16).ok())
            {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cidr_matches_on_the_prefix_only() {
        let c = Cidr::parse("10.1.2.0/23").unwrap();
        assert!(c.contains("10.1.3.255".parse().unwrap()));
        assert!(!c.contains("10.1.4.0".parse().unwrap()));
        assert!(Cidr::parse("192.168.0.7")
            .unwrap()
            .contains("192.168.0.7".parse().unwrap()));
        assert!(!Cidr::parse("192.168.0.7")
            .unwrap()
            .contains("192.168.0.8".parse().unwrap()));
        assert!(Cidr::parse("0.0.0.0/0")
            .unwrap()
            .contains("8.8.8.8".parse().unwrap()));
        assert!(Cidr::parse("fd00::/8")
            .unwrap()
            .contains("fd12::1".parse().unwrap()));
        assert!(!Cidr::parse("fd00::/8")
            .unwrap()
            .contains("fe80::1".parse().unwrap()));
        assert!(
            c.contains("::ffff:10.1.2.9".parse().unwrap()),
            "v4-mapped peer matches a v4 rule"
        );
        assert!(
            !c.contains("::ffff:10.1.4.0".parse().unwrap()),
            "v4-mapped peer outside a v4 rule"
        );
        let mapped = Cidr::parse("::ffff:10.0.0.0/104").unwrap();
        assert!(
            mapped.contains("10.9.9.9".parse().unwrap()),
            "v4 peer matches a v4-mapped v6 rule"
        );
        assert!(mapped.contains("::ffff:10.9.9.9".parse().unwrap()));
        assert!(!mapped.contains("11.0.0.1".parse().unwrap()));
        assert!(
            Cidr::parse("::/0")
                .unwrap()
                .contains("192.0.2.1".parse().unwrap()),
            "a v6 catch-all covers v4 peers on a dual-stack socket"
        );
        assert!(
            !Cidr::parse("10.0.0.0/8")
                .unwrap()
                .contains("fd00::a00:1".parse().unwrap()),
            "a v4 rule never matches a real v6 peer"
        );
        assert!(Cidr::parse("10.0.0.0/33").is_err());
        assert!(Cidr::parse("nope").is_err());
    }

    #[test]
    fn token_is_accepted_from_query_or_either_header_and_nothing_else() {
        assert!(token_matches("s3", Some("a=1&token=s3"), None, None));
        assert!(token_matches("s+3", Some("token=s%2B3"), None, None));
        assert!(token_matches("s3", None, Some("Bearer s3"), None));
        assert!(token_matches("s3", None, Some("bearer s3"), None));
        assert!(token_matches("s3", None, None, Some("s3")));
        assert!(!token_matches(
            "s3",
            Some("token=s4"),
            Some("Bearer nope"),
            Some("x")
        ));
        assert!(
            !token_matches("s3", None, Some("s3"), None),
            "Authorization needs the Bearer scheme"
        );
        assert!(!token_matches("s3", Some("mytoken=s3"), None, None));
        assert!(!token_matches("s3", None, None, None));
    }

    #[test]
    fn percent_decode_handles_edges() {
        assert_eq!(percent_decode("a%2Bb"), b"a+b");
        assert_eq!(percent_decode("100%"), b"100%");
        assert_eq!(percent_decode("%zz"), b"%zz");
        assert_eq!(percent_decode("%é"), "%é".as_bytes());
    }

    #[test]
    fn constant_time_compare_agrees_with_equality() {
        assert!(ct_eq(b"abc", b"abc"));
        assert!(!ct_eq(b"abc", b"abd"));
        assert!(!ct_eq(b"abc", b"abcd"));
        assert!(
            !ct_eq(b"abcd", b"abc"),
            "a longer presented value with the right prefix"
        );
        assert!(
            !ct_eq(b"abc\0", b"abc"),
            "zero padding does not satisfy the length check"
        );
        assert!(!ct_eq(b"", b"abc"));
        assert!(ct_eq(b"", b""));
    }
}
