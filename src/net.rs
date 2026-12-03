//! How we reach the EchoLink network: directly (UDP 5198-5199 and TCP 5200
//! from this computer) or through an EchoLink proxy.

use crate::config::Config;
use crate::proxy::{self, Listed, Proxy, Udp};
use anyhow::{Result, bail};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const AUTO_TRIES: usize = 10;
/// Public proxies timed at once to find the fastest.
const PROBE: usize = 30;
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

pub struct ProxyManager {
    /// None picks a Ready proxy from echolink.org's public list.
    fixed: Option<(String, u16)>,
    password: String,
    callsign: String,
    /// Our state/region from the configured location ("Anytown, AL" -> "AL").
    region: String,
    udp: Sender<Udp>,
    current: Mutex<Option<Proxy>>,
    /// Public proxies that failed us this run; auto mode skips them.
    bad: Mutex<Vec<String>>,
}

#[derive(Clone)]
pub enum Net {
    Direct,
    Proxy(Arc<ProxyManager>),
}

impl Net {
    /// From the config's `proxy` setting: absent/"" or "none" = direct,
    /// "auto" = public list, otherwise "host" or "host:port".
    /// Station traffic from a proxy goes to `udp`.
    pub fn from_config(cfg: &Config, udp: Sender<Udp>) -> Net {
        let setting = cfg.proxy.as_deref().unwrap_or("").trim();
        if setting.is_empty() || setting.eq_ignore_ascii_case("none") {
            return Net::Direct;
        }
        let fixed = (!setting.eq_ignore_ascii_case("auto")).then(|| match setting.rsplit_once(':') {
            Some((h, p)) if p.parse::<u16>().is_ok() => (h.to_string(), p.parse().unwrap()),
            _ => (setting.to_string(), proxy::DEFAULT_PORT),
        });
        Net::Proxy(Arc::new(ProxyManager {
            fixed,
            password: cfg.proxy_password.clone().unwrap_or_else(|| "PUBLIC".into()),
            callsign: cfg.callsign.clone(),
            region: cfg.location.rsplit(',').next().unwrap_or("").trim().to_string(),
            udp,
            current: Mutex::new(None),
            bad: Mutex::new(Vec::new()),
        }))
    }

    pub fn describe(&self) -> String {
        match self {
            Net::Direct => "direct".into(),
            Net::Proxy(m) => match m.current() {
                Some(p) => format!("via proxy {}", p.name()),
                None => "proxy not connected".into(),
            },
        }
    }
}

impl ProxyManager {
    /// The live proxy connection, if there is one. Never blocks.
    pub fn current(&self) -> Option<Proxy> {
        self.current.lock().unwrap().clone().filter(|p| p.dead().is_none())
    }

    pub fn is_down(&self) -> bool {
        self.current().is_none()
    }

    /// Drop the current proxy (e.g. it can't reach the directory), so the
    /// next `get()` connects to a different one.
    pub fn abandon(&self, why: &str) {
        if let Some(p) = self.current.lock().unwrap().take() {
            crate::log!("abandoning proxy {}: {why}", p.name());
            if self.fixed.is_none() {
                self.bad.lock().unwrap().push(p.name().to_string());
            }
            p.close(why);
        }
    }

    /// The live connection, connecting (or reconnecting) first if needed.
    pub fn get(&self) -> Result<Proxy> {
        if let Some(p) = self.current() {
            return Ok(p);
        }
        let candidates: Vec<(String, u16, String)> = match &self.fixed {
            Some((h, p)) => vec![(h.clone(), *p, String::new())],
            None => {
                let mut list = proxy::public_list()?;
                let bad = self.bad.lock().unwrap().clone();
                list.retain(|l| !bad.contains(&format!("{}:{}", l.host, l.port)));
                proxy::shuffle(&mut list);
                // The proxy that answers fastest adds the least audio delay, wherever the station is (outside
                // North America the order below puts proxies an ocean away first). Shuffled first, so that the
                // same proxies aren't always the ones timed when many are ready.
                let fastest = probe(list.iter().take(PROBE).cloned().collect());
                crate::log!("proxy list: {} public proxies ready, {} answered in time", list.len(), fastest.len());
                if fastest.is_empty() {
                    // Nearby proxies add less audio delay: same state first, then North America.
                    list.sort_by_key(|l| (!same_region(&l.location, &self.region), !looks_north_american(&l.location)));
                    list.into_iter().take(AUTO_TRIES).map(|l| (l.host, l.port, l.location)).collect()
                } else {
                    fastest
                        .into_iter()
                        .take(AUTO_TRIES)
                        .map(|(l, t)| (l.host, l.port, format!("{} ({} ms)", l.location, t.as_millis())))
                        .collect()
                }
            }
        };
        let mut errors = Vec::new();
        for (host, port, location) in candidates {
            match Proxy::connect(&host, port, &self.callsign, &self.password, self.udp.clone()) {
                Ok(p) => {
                    crate::log!("proxy connected: {host}:{port} {location}");
                    *self.current.lock().unwrap() = Some(p.clone());
                    return Ok(p);
                }
                Err(e) => {
                    crate::log!("proxy {host}:{port} failed: {e:#}");
                    errors.push(format!("{e:#}"));
                }
            }
        }
        bail!("couldn't connect to an EchoLink proxy: {}", errors.last().map(String::as_str).unwrap_or("none to try"))
    }
}

/// How long a TCP connection to a proxy takes, or None if it doesn't answer in time.
fn connect_time(host: &str, port: u16) -> Option<Duration> {
    let addr: SocketAddr = (host, port).to_socket_addrs().ok()?.find(SocketAddr::is_ipv4)?;
    let t0 = Instant::now();
    let s = TcpStream::connect_timeout(&addr, PROBE_TIMEOUT).ok()?;
    let took = t0.elapsed();
    drop(s);
    Some(took)
}

/// The proxies that answered, fastest first.
fn by_speed(timed: Vec<(Listed, Option<Duration>)>) -> Vec<(Listed, Duration)> {
    let mut ok: Vec<(Listed, Duration)> = timed.into_iter().filter_map(|(l, t)| t.map(|t| (l, t))).collect();
    ok.sort_by_key(|(_, t)| *t);
    ok
}

/// Times the proxies all at once (a thread each), so it takes at most PROBE_TIMEOUT.
fn probe(list: Vec<Listed>) -> Vec<(Listed, Duration)> {
    let handles: Vec<_> = list
        .into_iter()
        .map(|l| {
            std::thread::spawn(move || {
                let t = connect_time(&l.host, l.port);
                (l, t)
            })
        })
        .collect();
    by_speed(handles.into_iter().filter_map(|h| h.join().ok()).collect())
}

/// "Huntsville, AL" is in region "AL".
fn same_region(location: &str, region: &str) -> bool {
    !region.is_empty() && location.split([',', ' ']).any(|w| w.eq_ignore_ascii_case(region))
}

/// Locations like "Lenoir, North Carolina", "Silver Spring, MD" or "..., USA".
fn looks_north_american(location: &str) -> bool {
    const STATES: [&str; 63] = [
        "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA", "HI", "ID", "IL", "IN", "IA", "KS", "KY", "LA",
        "ME", "MD", "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ", "NM", "NY", "NC", "ND", "OH", "OK",
        "OR", "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY", "DC", "PR", "USA", "US",
        "ON", "QC", "BC", "AB", "MB", "SK", "NS", "NB", "Canada",
    ];
    // Only the first word after a comma counts ("City, ST ..."), so free text
    // like "permanent links OK" isn't taken for Oklahoma.
    let codes = location.split(',').skip(1).filter_map(|part| part.split(|c: char| !c.is_alphanumeric()).find(|w| !w.is_empty()));
    codes.into_iter().any(|w| STATES.contains(&w))
        || ["Carolina", "Virginia", "Alabama", "Georgia", "Florida", "Texas", "Tennessee", "Ohio", "California", "Maryland"]
            .iter()
            .any(|n| location.contains(n))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proxy_preference() {
        assert!(same_region("Huntsville, AL", "AL"));
        assert!(!same_region("Albany, NY", "AL"));
        assert!(looks_north_american("Silver Spring, MD FM19LB"));
        assert!(looks_north_american("Lenoir, North Carolina"));
        assert!(!looks_north_american("Hilversum, Netherlands"));
        assert!(!looks_north_american("Amsterdam, NL, no timeout, no restrictions"));
        assert!(!looks_north_american("EU server, no timeout, no restrictions, permanent links OK"));
        assert!(looks_north_american("Tulsa, OK"));
    }

    fn listed(host: &str) -> Listed {
        Listed { host: host.into(), port: 8100, location: String::new() }
    }

    #[test]
    fn fastest_first_and_silent_ones_left_out() {
        let ms = Duration::from_millis;
        let r = by_speed(vec![
            (listed("far"), Some(ms(180))),
            (listed("silent"), None),
            (listed("near"), Some(ms(25))),
            (listed("middle"), Some(ms(70))),
        ]);
        let order: Vec<&str> = r.iter().map(|(l, _)| l.host.as_str()).collect();
        assert_eq!(order, ["near", "middle", "far"]);
    }
}
