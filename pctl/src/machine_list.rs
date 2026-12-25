//! Pure machine-list syntax shared by Rinne's preview and the CLI. No DNS or I/O.
use serde::Serialize;
use std::collections::HashMap;
use std::net::Ipv4Addr;

pub const MAX_MACHINES: usize = 96;

#[derive(Debug, Serialize)]
pub struct Target {
    pub host: String,
    pub pctl_port: Option<u16>,
    // Map a preview row back to its original expression, including range members.
    input: usize,
}

#[derive(Debug, Default, Serialize)]
pub struct List {
    pub machines: Vec<Target>,
    pub duplicates: usize,
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Problem {
    Host,
    Port,
    Range,
    Conflict,
    Limit,
}

impl Problem {
    pub fn message(&self) -> &'static str {
        match self {
            Self::Host => "Use a private or loopback IPv4 address or a valid hostname",
            Self::Port => "Use a pctl port between 1024 and 65535",
            Self::Range => {
                "Use an ascending remote range, e.g. 10.0.0.2-4:8080 or node[01-03]:8080"
            }
            Self::Conflict => "The same host has different deployment modes or pctl ports",
            Self::Limit => "Use at most 96 machines",
        }
    }
}

pub fn valid_host(name: &str) -> bool {
    if let Ok(ip) = name.parse::<Ipv4Addr>() {
        return ip.is_private() || ip.is_loopback();
    }
    name.len() <= 253
        && name.starts_with(|c: char| c.is_ascii_alphabetic())
        && name.split('.').all(|part| {
            (1..=63).contains(&part.len())
                && !part.starts_with('-')
                && !part.ends_with('-')
                && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
}

// Expand just one numeric interval. Bound the span before allocating any names.
fn expand_one(
    value: &str,
    input: usize,
    mut push: impl FnMut(Target) -> Result<(), Problem>,
) -> Result<(), Problem> {
    let (name, port) = match value.split_once(':') {
        Some((name, port)) => {
            let port = port
                .parse::<u16>()
                .ok()
                .filter(|p| *p >= 1024 && !port.starts_with('+'))
                .ok_or(Problem::Port)?;
            (name, Some(port))
        }
        None => (value, None),
    };
    let mut add = |host: &str| {
        if !valid_host(host) {
            return Err(Problem::Host);
        }
        push(Target {
            host: host.to_ascii_lowercase(),
            pctl_port: port,
            input,
        })
    };
    let (prefix, interval, suffix, ipv4) = if let Some((prefix, rest)) = name.split_once('[') {
        let (interval, suffix) = rest.split_once(']').ok_or(Problem::Range)?;
        if !prefix.starts_with(|c: char| c.is_ascii_alphabetic()) {
            return Err(Problem::Range);
        }
        (prefix, interval, suffix, false)
    } else if name.starts_with(|c: char| c.is_ascii_digit()) && name.contains('-') {
        let dot = name.rfind('.').ok_or(Problem::Range)? + 1;
        (&name[..dot], &name[dot..], "", true)
    } else {
        return add(name);
    };
    let (start, end) = interval.split_once('-').ok_or(Problem::Range)?;
    let number = |s: &str| {
        s.parse::<u32>()
            .ok()
            .filter(|n| !s.starts_with('+') && (!ipv4 || *n <= 255))
            .ok_or(Problem::Range)
    };
    let (lo, hi) = (number(start)?, number(end)?);
    if port.is_none()
        || lo > hi
        || (ipv4
            && [start, end]
                .iter()
                .any(|s| s.len() > 1 && s.starts_with('0')))
    {
        return Err(Problem::Range);
    }
    if prefix.len() + suffix.len() + start.len() > 253 {
        return Err(Problem::Host);
    }
    if hi - lo >= MAX_MACHINES as u32 {
        return Err(Problem::Limit);
    }
    let width = if !ipv4 && start.starts_with('0') {
        start.len()
    } else {
        0
    };
    for n in lo..=hi {
        add(&format!("{prefix}{n:0width$}{suffix}"))?;
    }
    Ok(())
}

/// Keep the first occurrence. Never let the hash table determine placement order.
pub fn expand(values: &[String]) -> Result<List, (usize, Problem)> {
    let mut list = List::default();
    let mut seen = HashMap::new();
    for (index, value) in values.iter().enumerate() {
        expand_one(value, index, |target| {
            if let Some(port) = seen.get(&target.host) {
                if *port != target.pctl_port {
                    return Err(Problem::Conflict);
                }
                list.duplicates += 1;
            } else {
                if list.machines.len() == MAX_MACHINES {
                    return Err(Problem::Limit);
                }
                seen.insert(target.host.clone(), target.pctl_port);
                list.machines.push(target);
            }
            Ok(())
        })
        .map_err(|problem| (index, problem))?;
    }
    Ok(list)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expands_in_order_preserving_padding_and_first_occurrence() {
        let list = expand(&[
            "10.0.0.7".into(),
            "Node[08-10].lan:8181".into(),
            "10.0.0.2-3:8080".into(),
            "NODE09.lan:8181".into(),
            "10.0.0.3-4:8080".into(),
        ])
        .unwrap();
        assert_eq!(list.duplicates, 2);
        let rows: Vec<_> = list
            .machines
            .iter()
            .map(|t| (t.host.as_str(), t.pctl_port))
            .collect();
        assert_eq!(
            rows,
            [
                ("10.0.0.7", None),
                ("node08.lan", Some(8181)),
                ("node09.lan", Some(8181)),
                ("node10.lan", Some(8181)),
                ("10.0.0.2", Some(8080)),
                ("10.0.0.3", Some(8080)),
                ("10.0.0.4", Some(8080)),
            ]
        );
    }

    #[test]
    fn bounds_ranges_and_identifies_the_bad_expression() {
        let check = |value: &str| expand(&["node01".into(), value.into()]);
        assert_eq!(
            check("10.0.0.1-95:8080").unwrap().machines.len(),
            MAX_MACHINES
        );
        for (value, issue) in [
            ("node01:8080", Problem::Conflict),
            ("node[1-96]:8080", Problem::Limit),
            ("node[0-4294967295]:8080", Problem::Limit),
            ("node[3-1]:8080", Problem::Range),
            ("node[1-2]", Problem::Range),
            ("10.0.0.0-256:8080", Problem::Range),
            ("host:65536", Problem::Port),
            ("host:1023", Problem::Port),
            ("10.0.0.1:8080:8080", Problem::Port),
            ("198.51.100.1", Problem::Host),
        ] {
            assert_eq!(check(value).unwrap_err(), (1, issue), "{value}");
        }
    }
}
