use std::{
    net::{IpAddr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use anyhow::{Context, bail};
use reqwest::header::LOCATION;

const MAX_REDIRECT_HOPS: usize = 3;

#[derive(Debug, Clone)]
pub struct ValidatedHttpUrl {
    pub url: url::Url,
    pub host: String,
    pub is_ip_literal: bool,
    pub addrs: Vec<SocketAddr>,
}

/// Returns true if `ip` belongs to a loopback, private, link-local, CGNAT, multicast,
/// unspecified, documentation, or otherwise non-public address range.
pub fn is_disallowed_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_disallowed_ipv4(v4),
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return is_disallowed_ipv4(mapped);
            }
            is_disallowed_ipv6(v6)
        }
    }
}

fn is_disallowed_ipv4(v4: std::net::Ipv4Addr) -> bool {
    let o = v4.octets();
    let is_cgnat = o[0] == 100 && (o[1] & 0b1100_0000) == 64; // 100.64.0.0/10
    let is_this_network = o[0] == 0; // 0.0.0.0/8
    let is_benchmark = o[0] == 198 && (o[1] & 0b1111_1110) == 18; // 198.18.0.0/15
    let is_reserved = o[0] >= 240; // 240.0.0.0/4 + broadcast
    let is_ietf_protocol = o[0] == 192 && o[1] == 0 && o[2] == 0; // 192.0.0.0/24
    v4.is_loopback()
        || v4.is_private()
        || v4.is_link_local()
        || v4.is_multicast()
        || v4.is_broadcast()
        || v4.is_unspecified()
        || v4.is_documentation()
        || is_cgnat
        || is_this_network
        || is_benchmark
        || is_reserved
        || is_ietf_protocol
}

fn is_disallowed_ipv6(v6: Ipv6Addr) -> bool {
    let seg = v6.segments();
    let is_site_local = (seg[0] & 0xffc0) == 0xfec0; // fec0::/10 deprecated site-local
    let is_doc = seg[0] == 0x2001 && seg[1] == 0x0db8; // 2001:db8::/32
    // Check legacy IPv4-compatible IPv6 `::w.x.y.z` (excluding `::` and `::1`).
    if seg[0] == 0 && seg[1] == 0 && seg[2] == 0 && seg[3] == 0 && seg[4] == 0 && seg[5] == 0 {
        let ipv4_compat = std::net::Ipv4Addr::new(
            (seg[6] >> 8) as u8,
            (seg[6] & 0xff) as u8,
            (seg[7] >> 8) as u8,
            (seg[7] & 0xff) as u8,
        );
        if v6.to_bits() > 1 && is_disallowed_ipv4(ipv4_compat) {
            return true;
        }
    }
    v6.is_loopback()
        || v6.is_unspecified()
        || v6.is_multicast()
        || v6.is_unique_local()
        || v6.is_unicast_link_local()
        || is_site_local
        || is_doc
}

/// Validates that `raw` is an `http://` or `https://` URL targeting a public non-internal IP
/// without embedded credentials.
pub async fn validate_public_http_url(raw: &str) -> anyhow::Result<ValidatedHttpUrl> {
    let parsed = url::Url::parse(raw.trim()).context("invalid URL")?;
    match parsed.scheme() {
        "http" | "https" => {}
        other => bail!("unsupported URL scheme {other:?}; only http/https allowed"),
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        bail!("URL credentials are not allowed");
    }
    let host_str = parsed
        .host_str()
        .map(str::trim)
        .filter(|h| !h.is_empty())
        .context("URL missing host")?
        .to_owned();
    let port = parsed.port_or_known_default().context("URL missing port")?;

    let host_clean = host_str
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(&host_str)
        .to_ascii_lowercase();
    if host_clean == "localhost"
        || host_clean.ends_with(".localhost")
        || host_clean.ends_with(".local")
        || host_clean.ends_with(".internal")
    {
        bail!("blocked internal hostname {host_str:?}");
    }

    if let Ok(ip) = host_clean.parse::<IpAddr>() {
        if is_disallowed_ip(ip) {
            bail!("blocked non-public IP address {ip}");
        }
        return Ok(ValidatedHttpUrl {
            url: parsed,
            host: host_clean,
            is_ip_literal: true,
            addrs: vec![SocketAddr::new(ip, port)],
        });
    }

    let resolved: Vec<SocketAddr> = match tokio::time::timeout(
        Duration::from_secs(5),
        tokio::net::lookup_host((host_clean.as_str(), port)),
    )
    .await
    {
        Ok(res) => res
            .with_context(|| format!("DNS lookup failed for {host_clean}"))?
            .collect(),
        Err(_) => bail!("DNS lookup timed out for {host_clean}"),
    };
    if resolved.is_empty() {
        bail!("DNS lookup returned no addresses for {host_clean}");
    }
    for addr in &resolved {
        if is_disallowed_ip(addr.ip()) {
            bail!(
                "blocked non-public resolved IP {} for host {}",
                addr.ip(),
                host_clean
            );
        }
    }

    Ok(ValidatedHttpUrl {
        url: parsed,
        host: host_clean,
        is_ip_literal: false,
        addrs: resolved,
    })
}

/// Downloads up to `max_bytes` from a public HTTP(S) URL with SSRF-checked redirect hops
/// (max 3 redirects), pinned DNS resolution per hop, and strict request timeout.
pub async fn fetch_public_url_bytes(
    raw: &str,
    timeout: Duration,
    max_bytes: usize,
    user_agent: &str,
) -> anyhow::Result<Vec<u8>> {
    crate::init_crypto_provider();
    let mut current = raw.trim().to_owned();

    for hop in 0..=MAX_REDIRECT_HOPS {
        let validated = validate_public_http_url(&current).await?;
        let mut builder = reqwest::Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(user_agent);
        if !validated.is_ip_literal {
            builder = builder.resolve_to_addrs(&validated.host, &validated.addrs);
        }
        let client = builder.build().context("build SSRF-guarded HTTP client")?;

        let mut resp = client
            .get(validated.url.clone())
            .send()
            .await
            .with_context(|| format!("GET {} failed", validated.url))?;

        if resp.status().is_redirection() {
            if hop == MAX_REDIRECT_HOPS {
                bail!("too many HTTP redirects");
            }
            let loc = resp
                .headers()
                .get(LOCATION)
                .and_then(|v| v.to_str().ok())
                .context("redirect response missing Location header")?;
            let next_url = validated
                .url
                .join(loc)
                .context("invalid redirect Location URL")?;
            current = next_url.to_string();
            continue;
        }

        if !resp.status().is_success() {
            bail!("HTTP request returned status {}", resp.status());
        }
        if let Some(cl) = resp.content_length()
            && cl > max_bytes as u64
        {
            bail!("remote response Content-Length {cl} exceeds limit {max_bytes}");
        }

        let mut out = Vec::with_capacity(
            resp.content_length()
                .map(|n| (n as usize).min(max_bytes).min(1024 * 1024))
                .unwrap_or(0),
        );
        while let Some(chunk) = resp.chunk().await.context("read response chunk")? {
            if out.len().saturating_add(chunk.len()) > max_bytes {
                bail!("remote response exceeded limit of {max_bytes} bytes");
            }
            out.extend_from_slice(&chunk);
        }
        return Ok(out);
    }

    bail!("redirect loop exhausted")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn validate_public_http_url_blocks_loopback_private_link_local_and_mapped_ips() {
        for bad in [
            "http://127.0.0.1/test",
            "http://10.0.0.1/test",
            "http://172.16.0.5/test",
            "http://192.168.1.1/test",
            "http://169.254.169.254/latest/meta-data/",
            "http://100.64.0.1/cgnat",
            "http://[::1]/test",
            "http://[::ffff:127.0.0.1]/test",
            "http://[fe80::1]/test",
            "http://[fc00::1]/test",
            "http://localhost/test",
            "ftp://1.1.1.1/file",
            "https://user:pass@1.1.1.1/secret",
        ] {
            assert!(
                validate_public_http_url(bad).await.is_err(),
                "expected {bad} to be rejected"
            );
        }

        let ok = validate_public_http_url("https://1.1.1.1/dns-query")
            .await
            .expect("public IP allowed");
        assert_eq!(ok.host, "1.1.1.1");
    }
}
