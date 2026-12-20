//! Small recursive-descent parser for the config-file subset used by v0.3.0.
//!
//! It understands maps (`{ key: value }`), arrays (`[ ... ]`), single- or
//! double-quoted strings, integers, floats, booleans, `#` and `//` comments.
//! It is intentionally not the complete NATS configuration language (no
//! variables, includes, environment interpolation or inheritance).

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    String(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    Array(Vec<Value>),
    Map(Vec<(String, Value)>),
}

impl Value {
    pub fn as_map(&self) -> Option<&[(String, Value)]> {
        match self {
            Value::Map(entries) => Some(entries),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[Value]> {
        match self {
            Value::Array(values) => Some(values),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::String(value) => Some(value),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int(value) => Some(*value),
            _ => None,
        }
    }
}

/// Case-insensitive last-wins lookup (nats-server lowercases config keys).
#[cfg(test)]
pub fn get<'a>(map: &'a [(String, Value)], key: &str) -> Option<&'a Value> {
    map.iter()
        .rev()
        .find(|(candidate, _)| candidate.eq_ignore_ascii_case(key))
        .map(|(_, value)| value)
}

#[derive(Debug, Clone, PartialEq)]
enum TokenKind {
    Word(String),
    String(String),
    LeftBrace,
    RightBrace,
    LeftBracket,
    RightBracket,
    Colon,
    Equals,
    Comma,
    Semicolon,
}

#[derive(Debug, Clone)]
struct Token {
    kind: TokenKind,
    line: usize,
}

fn is_delimiter(character: char) -> bool {
    character.is_whitespace()
        || matches!(
            character,
            '{' | '}' | '[' | ']' | ':' | '=' | ',' | ';' | '#' | '"' | '\''
        )
}

fn tokenize(text: &str) -> Result<Vec<Token>, String> {
    let mut tokens = Vec::new();
    let characters: Vec<char> = text.chars().collect();
    let mut index = 0;
    let mut line = 1usize;
    while index < characters.len() {
        let character = characters[index];
        if character == '\n' {
            line += 1;
            index += 1;
            continue;
        }
        if character.is_whitespace() {
            index += 1;
            continue;
        }
        if character == '#' {
            while index < characters.len() && characters[index] != '\n' {
                index += 1;
            }
            continue;
        }
        if character == '/' && index + 1 < characters.len() && characters[index + 1] == '/' {
            index += 2;
            while index < characters.len() && characters[index] != '\n' {
                index += 1;
            }
            continue;
        }
        if character == '"' || character == '\'' {
            let quote = character;
            let start_line = line;
            index += 1;
            let mut value = String::new();
            let mut closed = false;
            while index < characters.len() {
                let current = characters[index];
                index += 1;
                if current == quote {
                    closed = true;
                    break;
                }
                if current == '\\' {
                    if index >= characters.len() {
                        return Err(format!("line {start_line}: unterminated escape"));
                    }
                    let escaped = characters[index];
                    index += 1;
                    match escaped {
                        'n' => value.push('\n'),
                        'r' => value.push('\r'),
                        't' => value.push('\t'),
                        '\\' => value.push('\\'),
                        '"' => value.push('"'),
                        '\'' => value.push('\''),
                        other => {
                            value.push('\\');
                            value.push(other);
                        }
                    }
                } else {
                    if current == '\n' {
                        line += 1;
                    }
                    value.push(current);
                }
            }
            if !closed {
                return Err(format!("line {start_line}: unterminated quoted string"));
            }
            tokens.push(Token {
                kind: TokenKind::String(value),
                line: start_line,
            });
            continue;
        }

        let single = match character {
            '{' => Some(TokenKind::LeftBrace),
            '}' => Some(TokenKind::RightBrace),
            '[' => Some(TokenKind::LeftBracket),
            ']' => Some(TokenKind::RightBracket),
            ':' => Some(TokenKind::Colon),
            '=' => Some(TokenKind::Equals),
            ',' => Some(TokenKind::Comma),
            ';' => Some(TokenKind::Semicolon),
            _ => None,
        };
        if let Some(kind) = single {
            tokens.push(Token { kind, line });
            index += 1;
            continue;
        }

        let start = index;
        while index < characters.len() {
            let current = characters[index];
            if is_delimiter(current) {
                break;
            }
            if current == '/' && index + 1 < characters.len() && characters[index + 1] == '/' {
                break;
            }
            index += 1;
        }
        if start == index {
            return Err(format!("line {line}: unexpected character {character:?}"));
        }
        let word: String = characters[start..index].iter().collect();
        tokens.push(Token {
            kind: TokenKind::Word(word),
            line,
        });
    }
    Ok(tokens)
}

struct Parser {
    tokens: Vec<Token>,
    position: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.position)
    }

    fn next(&mut self) -> Result<Token, String> {
        let token = self
            .tokens
            .get(self.position)
            .cloned()
            .ok_or_else(|| "unexpected end of configuration".to_owned())?;
        self.position += 1;
        Ok(token)
    }

    fn skip_separators(&mut self) {
        while matches!(
            self.peek().map(|token| &token.kind),
            Some(TokenKind::Comma | TokenKind::Semicolon)
        ) {
            self.position += 1;
        }
    }

    fn parse_value(&mut self) -> Result<Value, String> {
        let token = self.next()?;
        match token.kind {
            TokenKind::String(value) => Ok(Value::String(value)),
            TokenKind::LeftBrace => Ok(Value::Map(self.parse_map(true)?)),
            TokenKind::LeftBracket => self.parse_array(),
            TokenKind::Word(word) => {
                if word.eq_ignore_ascii_case("true") {
                    Ok(Value::Bool(true))
                } else if word.eq_ignore_ascii_case("false") {
                    Ok(Value::Bool(false))
                } else if let Ok(integer) = word.parse::<i64>() {
                    Ok(Value::Int(integer))
                } else if word.contains('.') {
                    word.parse::<f64>()
                        .map(Value::Float)
                        .map_err(|_| format!("line {}: invalid number {word:?}", token.line))
                } else {
                    Ok(Value::String(word))
                }
            }
            other => Err(format!(
                "line {}: expected a value, got {other:?}",
                token.line
            )),
        }
    }

    fn parse_array(&mut self) -> Result<Value, String> {
        let mut values = Vec::new();
        loop {
            self.skip_separators();
            match self.peek().map(|token| &token.kind) {
                Some(TokenKind::RightBracket) => {
                    self.position += 1;
                    return Ok(Value::Array(values));
                }
                None => return Err("unterminated array in configuration".to_owned()),
                _ => values.push(self.parse_value()?),
            }
        }
    }

    fn parse_map(&mut self, closed: bool) -> Result<Vec<(String, Value)>, String> {
        let mut entries = Vec::new();
        loop {
            self.skip_separators();
            match self.peek().map(|token| &token.kind) {
                Some(TokenKind::RightBrace) if closed => {
                    self.position += 1;
                    return Ok(entries);
                }
                None if !closed => return Ok(entries),
                None => return Err("unterminated map/block in configuration".to_owned()),
                Some(TokenKind::RightBrace) => {
                    return Err("unexpected '}' in configuration".to_owned());
                }
                _ => {}
            }
            let key_token = self.next()?;
            let key = match key_token.kind {
                TokenKind::Word(word) | TokenKind::String(word) => word,
                other => {
                    return Err(format!(
                        "line {}: expected a key, got {other:?}",
                        key_token.line
                    ));
                }
            };
            match self.peek().map(|token| &token.kind) {
                Some(TokenKind::Colon | TokenKind::Equals) => {
                    self.position += 1;
                }
                Some(TokenKind::LeftBrace | TokenKind::LeftBracket) => {
                    // nats-server config syntax permits `authorization { ... }`
                    // without an explicit ':' or '='.
                }
                _ => {
                    let separator = self.next()?;
                    return Err(format!(
                        "line {}: expected ':', '=' or a block after key {key:?}",
                        separator.line
                    ));
                }
            }
            let value = self.parse_value()?;
            entries.push((key, value));
        }
    }
}

pub fn parse(text: &str) -> Result<Value, String> {
    let tokens = tokenize(text)?;
    let mut parser = Parser {
        tokens,
        position: 0,
    };
    let entries = parser.parse_map(false)?;
    if let Some(token) = parser.peek() {
        return Err(format!(
            "line {}: unexpected trailing token {:?}",
            token.line, token.kind
        ));
    }
    Ok(Value::Map(entries))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_nested_maps_arrays_and_comments() {
        let value = parse(
            r#"
            # heading
            port: 4222 // inline
            authorization {
                timeout: 0.25
                users: [
                    { user: "alice", password: "s3cret", permissions: {
                        publish: { allow: ["pub.*", "req.>"], deny: "pub.secret" }
                        subscribe: ["sub.*", "inbox.>"]
                    } }
                    { user: bob password: 'hunter2' }
                ]
            }
            ping_interval: "120ms"
            "#,
        )
        .unwrap();
        let root = value.as_map().unwrap();
        assert_eq!(get(root, "port"), Some(&Value::Int(4222)));
        let auth = get(root, "authorization").unwrap().as_map().unwrap();
        assert_eq!(get(auth, "timeout"), Some(&Value::Float(0.25)));
        let users = get(auth, "users").unwrap().as_array().unwrap();
        assert_eq!(users.len(), 2);
        let alice = users[0].as_map().unwrap();
        assert_eq!(get(alice, "user").unwrap().as_str(), Some("alice"));
        let bob = users[1].as_map().unwrap();
        assert_eq!(get(bob, "user").unwrap().as_str(), Some("bob"));
        assert_eq!(get(bob, "password").unwrap().as_str(), Some("hunter2"));
    }

    #[test]
    fn rejects_bad_syntax() {
        assert!(parse("authorization { user alice }").is_err());
        assert!(parse("users: [ { user: a }").is_err());
        assert!(parse("key: \"unterminated").is_err());
        assert!(parse("key: 1.2.3").is_err());
    }
}
