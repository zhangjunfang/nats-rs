//! Text protocol parsing for NATS clients.
//!
//! nats-server v2.15.4 parses these commands in `server/parser.go` and
//! validates their arguments in `processConnect`, `processPub`,
//! `processHeaderPub`, `parseSub`, and `processUnsub`.

/// Matches `parseSize` in upstream `server/util.go`: at most nine ASCII
/// digits, no sign, and no leading/trailing characters.
pub fn parse_size(token: &str) -> Option<usize> {
    if token.is_empty() || token.len() > 9 || !token.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    token.parse::<usize>().ok()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Connect(String),
    Ping,
    Pong,
    Sub {
        subject: String,
        queue: Option<String>,
        sid: String,
    },
    Unsub {
        sid: String,
        /// `None` represents an absent or malformed size. Upstream
        /// `parseSize` returns -1, which makes the UNSUB immediate.
        max: Option<u64>,
    },
    Pub {
        subject: String,
        reply: Option<String>,
        size: usize,
    },
    Hpub {
        subject: String,
        reply: Option<String>,
        header_len: usize,
        total_len: usize,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseCommandError {
    /// An unrecognised opcode/state transition: upstream sends
    /// `-ERR 'Unknown Protocol Operation'` and closes.
    UnknownProtocol,
    /// A recognised command whose arguments cannot be parsed: upstream
    /// returns an error from process* and closes without an inline sendErr
    /// (except for cases handled separately by the caller).
    Malformed,
}

fn split_args(input: &str) -> Vec<&str> {
    let mut args = Vec::new();
    let bytes = input.as_bytes();
    let mut start = None;
    for (index, byte) in bytes.iter().enumerate() {
        if *byte == b' ' || *byte == b'\t' {
            if let Some(begin) = start.take() {
                args.push(&input[begin..index]);
            }
        } else if start.is_none() {
            start = Some(index);
        }
    }
    if let Some(begin) = start {
        args.push(&input[begin..]);
    }
    args
}

fn find_opcode_split(line: &str) -> (usize, &str, &str) {
    let bytes = line.as_bytes();
    let split = bytes
        .iter()
        .position(|b| *b == b' ' || *b == b'\t')
        .unwrap_or(bytes.len());
    let op = &line[..split];
    let rest = if split == bytes.len() {
        ""
    } else {
        line[split..].trim_start_matches([' ', '\t'])
    };
    (split, op, rest)
}

/// Parse a control line after its trailing LF (and optional CR) has been
/// removed. The slice can contain arbitrary UTF-8 text.
pub fn parse_command(line: &str) -> Result<Command, ParseCommandError> {
    // Upstream reaches OP_PING/OP_PONG after exactly four opcode bytes and
    // then ignores every byte until LF (the state switch has no `default`
    // case). Consequently PING/PONG are accepted even with trailing text,
    // unlike SUB/PUB/CONNECT, which require a whitespace delimiter.
    let bytes = line.as_bytes();
    if bytes.len() >= 4 && bytes[..4].eq_ignore_ascii_case(b"PING") {
        return Ok(Command::Ping);
    }
    if bytes.len() >= 4 && bytes[..4].eq_ignore_ascii_case(b"PONG") {
        return Ok(Command::Pong);
    }

    let (split, op, rest) = find_opcode_split(line);
    if split == 0 || op.is_empty() {
        return Err(ParseCommandError::UnknownProtocol);
    }
    let has_delimiter = split < line.len();

    if op.eq_ignore_ascii_case("CONNECT") {
        if !has_delimiter || rest.is_empty() {
            return Err(ParseCommandError::Malformed);
        }
        return Ok(Command::Connect(rest.to_owned()));
    }

    if op.eq_ignore_ascii_case("SUB") {
        let args = split_args(rest);
        return match args.as_slice() {
            [subject, sid] => Ok(Command::Sub {
                subject: (*subject).to_owned(),
                queue: None,
                sid: (*sid).to_owned(),
            }),
            [subject, queue, sid] => Ok(Command::Sub {
                subject: (*subject).to_owned(),
                queue: Some((*queue).to_owned()),
                sid: (*sid).to_owned(),
            }),
            _ => Err(ParseCommandError::Malformed),
        };
    }

    if op.eq_ignore_ascii_case("UNSUB") {
        let args = split_args(rest);
        return match args.as_slice() {
            [sid] => Ok(Command::Unsub {
                sid: (*sid).to_owned(),
                max: None,
            }),
            [sid, max] => Ok(Command::Unsub {
                sid: (*sid).to_owned(),
                max: parse_size(max).map(|value| value as u64),
            }),
            _ => Err(ParseCommandError::Malformed),
        };
    }

    if op.eq_ignore_ascii_case("PUB") {
        let args = split_args(rest);
        return match args.as_slice() {
            [subject, size] => Ok(Command::Pub {
                subject: (*subject).to_owned(),
                reply: None,
                size: parse_size(size).ok_or(ParseCommandError::Malformed)?,
            }),
            [subject, reply, size] => Ok(Command::Pub {
                subject: (*subject).to_owned(),
                reply: Some((*reply).to_owned()),
                size: parse_size(size).ok_or(ParseCommandError::Malformed)?,
            }),
            _ => Err(ParseCommandError::Malformed),
        };
    }

    if op.eq_ignore_ascii_case("HPUB") {
        let args = split_args(rest);
        let (subject, reply, header_len, total_len) = match args.as_slice() {
            [subject, header_len, total_len] => (*subject, None, *header_len, *total_len),
            [subject, reply, header_len, total_len] => {
                (*subject, Some(*reply), *header_len, *total_len)
            }
            _ => return Err(ParseCommandError::Malformed),
        };
        let header_len = parse_size(header_len).ok_or(ParseCommandError::Malformed)?;
        let total_len = parse_size(total_len).ok_or(ParseCommandError::Malformed)?;
        if header_len > total_len {
            return Err(ParseCommandError::Malformed);
        }
        return Ok(Command::Hpub {
            subject: subject.to_owned(),
            reply: reply.map(str::to_owned),
            header_len,
            total_len,
        });
    }

    Err(ParseCommandError::UnknownProtocol)
}

/// Length of the command argument used by upstream control-line checks.
pub fn control_arg_len(line: &str) -> (bool, usize) {
    let bytes = line.as_bytes();
    let split = bytes
        .iter()
        .position(|b| *b == b' ' || *b == b'\t')
        .unwrap_or(bytes.len());
    let op = &line[..split];
    let is_connect = op.eq_ignore_ascii_case("CONNECT");
    let mut offset = split;
    while offset < bytes.len() && (bytes[offset] == b' ' || bytes[offset] == b'\t') {
        offset += 1;
    }
    (is_connect, line.len().saturating_sub(offset))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_size_matches_upstream_limits() {
        assert_eq!(parse_size("0"), Some(0));
        assert_eq!(parse_size("000000123"), Some(123));
        assert_eq!(parse_size("999999999"), Some(999_999_999));
        assert_eq!(parse_size("1000000000"), None);
        assert_eq!(parse_size("-1"), None);
        assert_eq!(parse_size("+1"), None);
        assert_eq!(parse_size("12x"), None);
        assert_eq!(parse_size(""), None);
    }

    #[test]
    fn command_parsing_is_case_insensitive_for_opcodes() {
        assert_eq!(parse_command("PING"), Ok(Command::Ping));
        assert_eq!(parse_command("ping"), Ok(Command::Ping));
        assert_eq!(parse_command("PoNg"), Ok(Command::Pong));
        assert_eq!(
            parse_command("sub  foo.*  workers  9"),
            Ok(Command::Sub {
                subject: "foo.*".into(),
                queue: Some("workers".into()),
                sid: "9".into(),
            })
        );
        assert_eq!(
            parse_command("UNSUB 9 0012"),
            Ok(Command::Unsub {
                sid: "9".into(),
                max: Some(12),
            })
        );
    }

    #[test]
    fn pub_and_hpub_argument_shapes() {
        assert_eq!(
            parse_command("PUB foo _INBOX.x 5"),
            Ok(Command::Pub {
                subject: "foo".into(),
                reply: Some("_INBOX.x".into()),
                size: 5,
            })
        );
        assert_eq!(
            parse_command("HPUB foo 12 15"),
            Ok(Command::Hpub {
                subject: "foo".into(),
                reply: None,
                header_len: 12,
                total_len: 15,
            })
        );
        assert_eq!(
            parse_command("HPUB foo reply 12 15"),
            Ok(Command::Hpub {
                subject: "foo".into(),
                reply: Some("reply".into()),
                header_len: 12,
                total_len: 15,
            })
        );
        assert_eq!(
            parse_command("HPUB foo 16 15"),
            Err(ParseCommandError::Malformed)
        );
        assert_eq!(
            parse_command("PUB foo 12 15"),
            Ok(Command::Pub {
                subject: "foo".into(),
                reply: Some("12".into()),
                size: 15,
            })
        );
        assert_eq!(
            parse_command("PUB foo 12 15 16"),
            Err(ParseCommandError::Malformed)
        );
    }

    #[test]
    fn malformed_and_unknown_commands_are_separated() {
        assert_eq!(parse_command(""), Err(ParseCommandError::UnknownProtocol));
        assert_eq!(
            parse_command("HELLO"),
            Err(ParseCommandError::UnknownProtocol)
        );
        // Once upstream reaches OP_PING/OP_PONG, bytes before LF are ignored.
        assert_eq!(parse_command("PING "), Ok(Command::Ping));
        assert_eq!(parse_command("PINGjunk"), Ok(Command::Ping));
        assert_eq!(parse_command("pong-trailing"), Ok(Command::Pong));
        assert_eq!(parse_command("SUB foo"), Err(ParseCommandError::Malformed));
        assert_eq!(
            parse_command("PUB foo x"),
            Err(ParseCommandError::Malformed)
        );
    }

    #[test]
    fn connect_preserves_json_whitespace() {
        assert_eq!(
            parse_command("CONNECT {\"verbose\": false, \"name\": \"a b\"}"),
            Ok(Command::Connect(
                "{\"verbose\": false, \"name\": \"a b\"}".into()
            ))
        );
        assert_eq!(parse_command("CONNECT"), Err(ParseCommandError::Malformed));
    }

    #[test]
    fn control_argument_length_excludes_opcode_and_leading_spaces() {
        assert_eq!(control_arg_len("SUB foo 1"), (false, 5));
        assert_eq!(control_arg_len("CONNECT {\"x\":1}"), (true, 7));
        assert_eq!(control_arg_len("PING"), (false, 0));
    }
}
