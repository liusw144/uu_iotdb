// Ported from: iotdb-core/antlr/src/main/antlr4/org/apache/iotdb/db/qp/sql/SqlLexer.g4

use iotdb_common::{IoTDBError, Result, TSStatusCode};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenKind {
    Word(String),
    BacktickIdent(String),
    SingleQuoted(String),
    DoubleQuoted(String),
    Number(String),
    Dot,
    Comma,
    LParen,
    RParen,
    LBracket,
    RBracket,
    LBrace,
    RBrace,
    Semi,
    Eq,
    EqEq,
    Neq,
    Lt,
    Le,
    Gt,
    Ge,
    Plus,
    Minus,
    Star,
    DoubleStar,
    Slash,
    Percent,
    Bang,
    Colon,
    AndAnd,
    OrOr,
    RegexEq,
    Eof,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token {
    pub kind: TokenKind,
    pub pos: usize,
}

impl Token {
    pub fn is_keyword(&self, kw: &str) -> bool {
        matches!(&self.kind, TokenKind::Word(w) if w.eq_ignore_ascii_case(kw))
    }

    pub fn text(&self) -> String {
        match &self.kind {
            TokenKind::Word(s) | TokenKind::Number(s) => s.clone(),
            TokenKind::BacktickIdent(s) => format!("`{s}`"),
            TokenKind::SingleQuoted(s) => format!("'{s}'"),
            TokenKind::DoubleQuoted(s) => format!("\"{s}\""),
            TokenKind::Dot => ".".to_string(),
            TokenKind::Comma => ",".to_string(),
            TokenKind::LParen => "(".to_string(),
            TokenKind::RParen => ")".to_string(),
            TokenKind::LBracket => "[".to_string(),
            TokenKind::RBracket => "]".to_string(),
            TokenKind::LBrace => "{".to_string(),
            TokenKind::RBrace => "}".to_string(),
            TokenKind::Semi => ";".to_string(),
            TokenKind::Eq => "=".to_string(),
            TokenKind::EqEq => "==".to_string(),
            TokenKind::Neq => "!=".to_string(),
            TokenKind::Lt => "<".to_string(),
            TokenKind::Le => "<=".to_string(),
            TokenKind::Gt => ">".to_string(),
            TokenKind::Ge => ">=".to_string(),
            TokenKind::Plus => "+".to_string(),
            TokenKind::Minus => "-".to_string(),
            TokenKind::Star => "*".to_string(),
            TokenKind::DoubleStar => "**".to_string(),
            TokenKind::Slash => "/".to_string(),
            TokenKind::Percent => "%".to_string(),
            TokenKind::Bang => "!".to_string(),
            TokenKind::Colon => ":".to_string(),
            TokenKind::AndAnd => "&&".to_string(),
            TokenKind::OrOr => "||".to_string(),
            TokenKind::RegexEq => "=~".to_string(),
            TokenKind::Eof => String::new(),
        }
    }
}

/// Tokenizes an IoTDB tree-model SQL string.
pub fn tokenize(input: &str) -> Result<Vec<Token>> {
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut tokens = Vec::new();

    while i < len {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comments: `-- ...` or `// ...`
        if (b == b'-' && i + 1 < len && bytes[i + 1] == b'-')
            || (b == b'/' && i + 1 < len && bytes[i + 1] == b'/')
        {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment: `/* ... */`
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            let start = i;
            i += 2;
            let mut closed = false;
            while i + 1 < len {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err(IoTDBError::status(
                    TSStatusCode::SqlParseError,
                    format!("unterminated block comment at offset {start}"),
                ));
            }
            continue;
        }

        let pos = i;
        match b {
            b'`' => {
                i += 1;
                let mut val = String::new();
                let mut closed = false;
                while i < len {
                    let ch = input[i..].chars().next().unwrap();
                    i += ch.len_utf8();
                    if ch == '`' {
                        if i < len && bytes[i] == b'`' {
                            val.push('`');
                            i += 1;
                        } else {
                            closed = true;
                            break;
                        }
                    } else {
                        val.push(ch);
                    }
                }
                if !closed {
                    return Err(IoTDBError::status(
                        TSStatusCode::SqlParseError,
                        format!("unterminated backtick identifier at offset {pos}"),
                    ));
                }
                tokens.push(Token {
                    kind: TokenKind::BacktickIdent(val),
                    pos,
                });
            }
            b'\'' | b'"' => {
                let quote = b as char;
                i += 1;
                let mut val = String::new();
                let mut closed = false;
                while i < len {
                    let ch = input[i..].chars().next().unwrap();
                    i += ch.len_utf8();
                    if ch == '\\' && i < len {
                        let next = input[i..].chars().next().unwrap();
                        i += next.len_utf8();
                        match next {
                            'n' => val.push('\n'),
                            'r' => val.push('\r'),
                            't' => val.push('\t'),
                            '\\' => val.push('\\'),
                            '\'' => val.push('\''),
                            '"' => val.push('"'),
                            other => {
                                val.push('\\');
                                val.push(other);
                            }
                        }
                    } else if ch == quote {
                        if i < len && bytes[i] == b {
                            val.push(quote);
                            i += 1;
                        } else {
                            closed = true;
                            break;
                        }
                    } else {
                        val.push(ch);
                    }
                }
                if !closed {
                    return Err(IoTDBError::status(
                        TSStatusCode::SqlParseError,
                        format!("unterminated string literal at offset {pos}"),
                    ));
                }
                let kind = if b == b'\'' {
                    TokenKind::SingleQuoted(val)
                } else {
                    TokenKind::DoubleQuoted(val)
                };
                tokens.push(Token { kind, pos });
            }
            b'.' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::Dot,
                    pos,
                });
            }
            b',' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::Comma,
                    pos,
                });
            }
            b'(' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::LParen,
                    pos,
                });
            }
            b')' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::RParen,
                    pos,
                });
            }
            b'[' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::LBracket,
                    pos,
                });
            }
            b']' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::RBracket,
                    pos,
                });
            }
            b'{' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::LBrace,
                    pos,
                });
            }
            b'}' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::RBrace,
                    pos,
                });
            }
            b';' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::Semi,
                    pos,
                });
            }
            b'+' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::Plus,
                    pos,
                });
            }
            b'-' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::Minus,
                    pos,
                });
            }
            b'/' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::Slash,
                    pos,
                });
            }
            b'%' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::Percent,
                    pos,
                });
            }
            b':' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::Colon,
                    pos,
                });
            }
            b'*' => {
                if i + 1 < len && bytes[i + 1] == b'*' {
                    i += 2;
                    tokens.push(Token {
                        kind: TokenKind::DoubleStar,
                        pos,
                    });
                } else {
                    i += 1;
                    tokens.push(Token {
                        kind: TokenKind::Star,
                        pos,
                    });
                }
            }
            b'=' => {
                if i + 1 < len && bytes[i + 1] == b'=' {
                    i += 2;
                    tokens.push(Token {
                        kind: TokenKind::EqEq,
                        pos,
                    });
                } else if i + 1 < len && bytes[i + 1] == b'~' {
                    i += 2;
                    tokens.push(Token {
                        kind: TokenKind::RegexEq,
                        pos,
                    });
                } else {
                    i += 1;
                    tokens.push(Token {
                        kind: TokenKind::Eq,
                        pos,
                    });
                }
            }
            b'!' => {
                if i + 1 < len && bytes[i + 1] == b'=' {
                    i += 2;
                    tokens.push(Token {
                        kind: TokenKind::Neq,
                        pos,
                    });
                } else {
                    i += 1;
                    tokens.push(Token {
                        kind: TokenKind::Bang,
                        pos,
                    });
                }
            }
            b'<' => {
                if i + 1 < len && bytes[i + 1] == b'=' {
                    i += 2;
                    tokens.push(Token {
                        kind: TokenKind::Le,
                        pos,
                    });
                } else if i + 1 < len && bytes[i + 1] == b'>' {
                    i += 2;
                    tokens.push(Token {
                        kind: TokenKind::Neq,
                        pos,
                    });
                } else {
                    i += 1;
                    tokens.push(Token {
                        kind: TokenKind::Lt,
                        pos,
                    });
                }
            }
            b'>' => {
                if i + 1 < len && bytes[i + 1] == b'=' {
                    i += 2;
                    tokens.push(Token {
                        kind: TokenKind::Ge,
                        pos,
                    });
                } else {
                    i += 1;
                    tokens.push(Token {
                        kind: TokenKind::Gt,
                        pos,
                    });
                }
            }
            b'&' => {
                if i + 1 < len && bytes[i + 1] == b'&' {
                    i += 2;
                    tokens.push(Token {
                        kind: TokenKind::AndAnd,
                        pos,
                    });
                } else {
                    i += 1;
                    tokens.push(Token {
                        kind: TokenKind::Word("&".to_string()),
                        pos,
                    });
                }
            }
            b'|' => {
                if i + 1 < len && bytes[i + 1] == b'|' {
                    i += 2;
                    tokens.push(Token {
                        kind: TokenKind::OrOr,
                        pos,
                    });
                } else {
                    i += 1;
                    tokens.push(Token {
                        kind: TokenKind::Word("|".to_string()),
                        pos,
                    });
                }
            }
            b'0'..=b'9' => {
                let start = i;
                while i < len && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                // Check for hex literal `0x...` or digit-leading identifier/duration like `1d`, `2020-01-01`, `123abc`.
                if i < len
                    && (bytes[i] == b'x' || bytes[i] == b'X')
                    && i - start == 1
                    && bytes[start] == b'0'
                {
                    i += 1;
                    while i < len && bytes[i].is_ascii_hexdigit() {
                        i += 1;
                    }
                    tokens.push(Token {
                        kind: TokenKind::Word(input[start..i].to_string()),
                        pos,
                    });
                } else if i < len
                    && bytes[i] == b'.'
                    && i + 1 < len
                    && bytes[i + 1].is_ascii_digit()
                {
                    // Float literal or numeric path segment (disambiguated in parser if preceded by `.`).
                    i += 1;
                    while i < len && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                    if i < len && (bytes[i] == b'e' || bytes[i] == b'E') {
                        let exp_start = i;
                        i += 1;
                        if i < len && (bytes[i] == b'+' || bytes[i] == b'-') {
                            i += 1;
                        }
                        if i < len && bytes[i].is_ascii_digit() {
                            while i < len && bytes[i].is_ascii_digit() {
                                i += 1;
                            }
                        } else {
                            i = exp_start;
                        }
                    }
                    tokens.push(Token {
                        kind: TokenKind::Number(input[start..i].to_string()),
                        pos,
                    });
                } else if i < len && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
                    // Scientific notation `1e5` / `1e-5` OR duration `10ms` / digit-leading node name `001a`.
                    if (bytes[i] == b'e' || bytes[i] == b'E')
                        && i + 1 < len
                        && (bytes[i + 1].is_ascii_digit()
                            || ((bytes[i + 1] == b'+' || bytes[i + 1] == b'-')
                                && i + 2 < len
                                && bytes[i + 2].is_ascii_digit()))
                    {
                        i += 1;
                        if bytes[i] == b'+' || bytes[i] == b'-' {
                            i += 1;
                        }
                        while i < len && bytes[i].is_ascii_digit() {
                            i += 1;
                        }
                        tokens.push(Token {
                            kind: TokenKind::Number(input[start..i].to_string()),
                            pos,
                        });
                    } else {
                        while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                            i += 1;
                        }
                        tokens.push(Token {
                            kind: TokenKind::Word(input[start..i].to_string()),
                            pos,
                        });
                    }
                } else {
                    tokens.push(Token {
                        kind: TokenKind::Number(input[start..i].to_string()),
                        pos,
                    });
                }
            }
            _ => {
                let ch = input[i..].chars().next().unwrap();
                if ch.is_alphabetic() || ch == '_' || ch == '$' || ch == '@' || ch == '#' {
                    let start = i;
                    i += ch.len_utf8();
                    while i < len {
                        let c = input[i..].chars().next().unwrap();
                        if c.is_alphanumeric() || c == '_' || c == '$' || c == '@' || c == '#' {
                            i += c.len_utf8();
                        } else {
                            break;
                        }
                    }
                    tokens.push(Token {
                        kind: TokenKind::Word(input[start..i].to_string()),
                        pos,
                    });
                } else {
                    return Err(IoTDBError::status(
                        TSStatusCode::SqlParseError,
                        format!("unexpected character '{ch}' at offset {pos}"),
                    ));
                }
            }
        }
    }

    tokens.push(Token {
        kind: TokenKind::Eof,
        pos: len,
    });
    Ok(tokens)
}
