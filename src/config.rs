use std::fs;
use std::io;
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::time::Duration;

/// Runtime options for the v0.2 governance server.
///
/// Defaults follow `server/const.go` and `server/opts.go` in nats-server
/// v2.15.4: `0.0.0.0:4222`, 1 MiB payload, 4 KiB control line, 64 KiB CONNECT
/// line, 64K connections, unlimited subscriptions per connection, a 2 minute
/// ping interval, at most 2 outstanding pings and a 2 second auth timeout.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub addr: IpAddr,
    pub port: u16,
    pub server_name: Option<String>,
    pub max_payload: usize,
    pub max_control_line: usize,
    pub max_connect_line: usize,
    /// Mirrors upstream `MaxConn`: a negative value rejects every client.
    pub max_connections: i64,
    /// `None` means unlimited, matching upstream `MaxSubs == 0`.
    pub max_subscriptions: Option<usize>,
    pub ping_interval: Duration,
    pub max_pings_out: usize,
    pub username: Option<String>,
    pub password: Option<String>,
    pub auth_token: Option<String>,
    pub auth_timeout: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            addr: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            port: 4222,
            server_name: None,
            max_payload: 1024 * 1024,
            max_control_line: 4096,
            max_connect_line: 64 * 1024,
            max_connections: 64 * 1024,
            max_subscriptions: None,
            ping_interval: Duration::from_secs(120),
            max_pings_out: 2,
            username: None,
            password: None,
            auth_token: None,
            auth_timeout: Duration::from_secs(2),
        }
    }
}

fn nonempty(value: &Option<String>) -> Option<&str> {
    value.as_deref().filter(|candidate| !candidate.is_empty())
}

impl ServerConfig {
    /// Upstream `configureAuthorization` sets `auth_required` when a simple
    /// username or authorization token is non-empty. A password by itself
    /// does not enable authentication.
    pub fn auth_required(&self) -> bool {
        nonempty(&self.auth_token).is_some() || nonempty(&self.username).is_some()
    }

    /// Checks simple token or username/password auth. As in upstream
    /// `processClientOrLeafAuthentication`, a non-empty token takes precedence
    /// over a configured username/password pair.
    pub fn credentials_match(
        &self,
        username: Option<&str>,
        password: Option<&str>,
        token: Option<&str>,
    ) -> bool {
        if let Some(expected) = nonempty(&self.auth_token) {
            return constant_time_eq(expected.as_bytes(), token.unwrap_or("").as_bytes());
        }
        if let Some(expected_user) = nonempty(&self.username) {
            let user_ok =
                constant_time_eq(expected_user.as_bytes(), username.unwrap_or("").as_bytes());
            let expected_password = self.password.as_deref().unwrap_or("");
            let password_ok = constant_time_eq(
                expected_password.as_bytes(),
                password.unwrap_or("").as_bytes(),
            );
            return user_ok & password_ok;
        }
        true
    }

    /// Load the v0.2.0 top-level scalar subset of the nats-server config file.
    ///
    /// Supported keys: `host`/`net`, `port`, `server_name`, `max_payload`,
    /// `max_control_line`, `max_connect_line`, `max_connections`/`max_conn`,
    /// `max_subscriptions`/`max_subs`, `ping_interval`, `ping_max`.
    /// Blocks, arrays and all other upstream keys are rejected explicitly.
    pub fn apply_config_text(&mut self, text: &str) -> Result<(), String> {
        for (line_index, raw_line) in text.lines().enumerate() {
            let line_number = line_index + 1;
            let without_comment = strip_inline_comment(raw_line)?;
            let line = without_comment.trim();
            if line.is_empty() {
                continue;
            }
            let line = line.trim_end_matches(';').trim();
            if line.contains('{') || line.contains('}') {
                return Err(format!(
                    "line {line_number}: configuration blocks are not supported by the v0.2.0 subset"
                ));
            }
            let separator = line
                .char_indices()
                .find(|(_, character)| *character == ':' || *character == '=')
                .map(|(index, _)| index)
                .ok_or_else(|| format!("line {line_number}: expected key: value"))?;
            let key = line[..separator].trim();
            let raw_value = line[separator + 1..].trim();
            let (value, quoted) = unquote(raw_value)
                .ok_or_else(|| format!("line {line_number}: unterminated quoted string"))?;
            let invalid = |expected: &str| {
                format!("line {line_number}: {key} must be {expected}, got {raw_value:?}")
            };
            match key {
                "host" | "net" => {
                    self.addr = value
                        .parse::<IpAddr>()
                        .map_err(|_| invalid("an IP address"))?;
                }
                "port" => {
                    let port = value
                        .parse::<i64>()
                        .map_err(|_| invalid("an integer port"))?;
                    self.port = match port {
                        -1 => 0,
                        0 => 4222,
                        port @ 1..=65535 => port as u16,
                        _ => return Err(invalid("-1 or 0..=65535")),
                    };
                }
                "server_name" => self.server_name = Some(value.to_owned()),
                "max_payload" => {
                    self.max_payload = value
                        .parse::<usize>()
                        .map_err(|_| invalid("a non-negative integer"))?;
                }
                "max_control_line" => {
                    self.max_control_line = value
                        .parse::<usize>()
                        .map_err(|_| invalid("a non-negative integer"))?;
                }
                "max_connect_line" => {
                    self.max_connect_line = value
                        .parse::<usize>()
                        .map_err(|_| invalid("a non-negative integer"))?;
                }
                "max_connections" | "max_conn" => {
                    let limit = value.parse::<i64>().map_err(|_| invalid("an integer"))?;
                    // Upstream parser: a config value of 0 becomes -1 (reject
                    // all); an absent key later normalizes to 64K.
                    self.max_connections = if limit == 0 { -1 } else { limit };
                }
                "max_subscriptions" | "max_subs" => {
                    let limit = value
                        .parse::<usize>()
                        .map_err(|_| invalid("a non-negative integer"))?;
                    self.max_subscriptions = (limit > 0).then_some(limit);
                }
                "ping_interval" => {
                    let duration = parse_duration(&value, quoted)
                        .ok_or_else(|| invalid("a Go-style duration or seconds"))?;
                    self.ping_interval = if duration.is_zero() {
                        Duration::from_secs(120)
                    } else {
                        duration
                    };
                }
                "ping_max" => {
                    let limit = value
                        .parse::<usize>()
                        .map_err(|_| invalid("a non-negative integer"))?;
                    self.max_pings_out = if limit == 0 { 2 } else { limit };
                }
                _ => {
                    return Err(format!(
                        "line {line_number}: unsupported configuration key {key:?}"
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn load_config_file(&mut self, path: &Path) -> io::Result<()> {
        let text = fs::read_to_string(path)?;
        self.apply_config_text(&text)
            .map_err(|message| io::Error::new(io::ErrorKind::InvalidData, message))
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let length = left.len().max(right.len());
    let mut difference = left.len() ^ right.len();
    for index in 0..length {
        let a = left.get(index).copied().unwrap_or(0);
        let b = right.get(index).copied().unwrap_or(0);
        difference |= usize::from(a ^ b);
    }
    difference == 0
}

fn strip_inline_comment(line: &str) -> Result<String, String> {
    let mut output = String::new();
    let mut quoted = false;
    let mut escaped = false;
    let chars: Vec<char> = line.chars().collect();
    let mut index = 0;
    while index < chars.len() {
        let character = chars[index];
        if quoted {
            output.push(character);
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '"' {
                quoted = false;
            }
            index += 1;
            continue;
        }
        if character == '"' {
            quoted = true;
            output.push(character);
            index += 1;
            continue;
        }
        if character == '#'
            || (character == '/' && chars.get(index + 1).is_some_and(|next| *next == '/'))
        {
            break;
        }
        output.push(character);
        index += 1;
    }
    if quoted {
        return Err("unterminated quoted string".to_owned());
    }
    Ok(output)
}

/// Returns `(value, was_quoted)`.
fn unquote(raw: &str) -> Option<(String, bool)> {
    if raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"') {
        let inner = &raw[1..raw.len() - 1];
        let mut output = String::new();
        let mut escaped = false;
        for character in inner.chars() {
            if escaped {
                match character {
                    'n' => output.push('\n'),
                    'r' => output.push('\r'),
                    't' => output.push('\t'),
                    '"' => output.push('"'),
                    '\\' => output.push('\\'),
                    _ => return None,
                }
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else {
                output.push(character);
            }
        }
        if escaped {
            return None;
        }
        Some((output, true))
    } else if raw.starts_with('"') || raw.ends_with('"') {
        None
    } else {
        Some((raw.to_owned(), false))
    }
}

/// Mirrors upstream `parseDuration`: quoted strings use Go duration syntax;
/// unquoted integers are interpreted as seconds.
fn parse_duration(value: &str, quoted: bool) -> Option<Duration> {
    if !quoted {
        return value.parse::<u64>().ok().map(Duration::from_secs);
    }
    if value.is_empty() {
        return None;
    }
    let bytes = value.as_bytes();
    let mut index = 0;
    let mut total_nanos: u128 = 0;
    while index < bytes.len() {
        let number_start = index;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
        }
        if number_start == index {
            return None;
        }
        let number: u128 = value[number_start..index].parse().ok()?;
        let unit_start = index;
        while index < bytes.len() && !bytes[index].is_ascii_digit() {
            index += 1;
        }
        let unit = &value[unit_start..index];
        let multiplier: u128 = match unit {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60 * 1_000_000_000,
            "h" => 60 * 60 * 1_000_000_000,
            _ => return None,
        };
        total_nanos = total_nanos.checked_add(number.checked_mul(multiplier)?)?;
    }
    let seconds = u64::try_from(total_nanos / 1_000_000_000).ok()?;
    let nanos = u32::try_from(total_nanos % 1_000_000_000).ok()?;
    Some(Duration::new(seconds, nanos))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_upstream_governance_values() {
        let config = ServerConfig::default();
        assert_eq!(config.max_connections, 65_536);
        assert_eq!(config.max_subscriptions, None);
        assert_eq!(config.ping_interval, Duration::from_secs(120));
        assert_eq!(config.max_pings_out, 2);
        assert_eq!(config.auth_timeout, Duration::from_secs(2));
        assert!(!config.auth_required());
    }

    #[test]
    fn config_file_subset_parses_upstream_scalar_names() {
        let mut config = ServerConfig::default();
        config
            .apply_config_text(
                r#"
                # comment
                host: "127.0.0.1"
                port: 14222 // random test port
                server_name: "cfg"
                max_connections: 3
                max_subscriptions: 2
                ping_interval: "120ms"
                ping_max: 4
                max_payload: 2048
                max_control_line: 8192
                max_connect_line: 32768
                "#,
            )
            .unwrap();
        assert_eq!(config.addr, IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_eq!(config.port, 14222);
        assert_eq!(config.server_name.as_deref(), Some("cfg"));
        assert_eq!(config.max_connections, 3);
        assert_eq!(config.max_subscriptions, Some(2));
        assert_eq!(config.ping_interval, Duration::from_millis(120));
        assert_eq!(config.max_pings_out, 4);
        assert_eq!(config.max_payload, 2048);
        assert_eq!(config.max_control_line, 8192);
        assert_eq!(config.max_connect_line, 32768);
    }

    #[test]
    fn zero_values_follow_upstream_normalization() {
        let mut config = ServerConfig::default();
        config
            .apply_config_text(
                "max_connections: 0\nmax_subscriptions: 0\nping_interval: \"0s\"\nping_max: 0\n",
            )
            .unwrap();
        assert_eq!(config.max_connections, -1);
        assert_eq!(config.max_subscriptions, None);
        assert_eq!(config.ping_interval, Duration::from_secs(120));
        assert_eq!(config.max_pings_out, 2);

        let mut seconds = ServerConfig::default();
        seconds.apply_config_text("ping_interval: 3\n").unwrap();
        assert_eq!(seconds.ping_interval, Duration::from_secs(3));
    }

    #[test]
    fn unsupported_blocks_and_keys_fail_loudly() {
        let mut config = ServerConfig::default();
        assert!(
            config
                .apply_config_text("authorization { user: a }\n")
                .is_err()
        );
        assert!(config.apply_config_text("jetstream: true\n").is_err());
        assert!(
            config
                .apply_config_text("ping_interval: \"bad\"\n")
                .is_err()
        );
    }

    #[test]
    fn token_takes_precedence_and_auth_requires_user_or_token() {
        let mut config = ServerConfig {
            username: Some("alice".into()),
            password: Some("secret".into()),
            ..ServerConfig::default()
        };
        assert!(config.auth_required());
        assert!(config.credentials_match(Some("alice"), Some("secret"), None));
        assert!(!config.credentials_match(Some("alice"), Some("wrong"), None));
        assert!(!config.credentials_match(Some("bob"), Some("secret"), None));

        config.auth_token = Some("tok".into());
        assert!(config.credentials_match(None, None, Some("tok")));
        assert!(!config.credentials_match(Some("alice"), Some("secret"), None));

        let password_only = ServerConfig {
            password: Some("secret".into()),
            ..ServerConfig::default()
        };
        assert!(!password_only.auth_required());
        assert!(password_only.credentials_match(None, None, None));
    }
}
