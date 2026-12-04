//! Hand-written lexer for the v0 SQL subset.

use crate::error::SqlError;
use crate::location::Location;

#[derive(Clone, Debug)]
pub(crate) struct Token {
    pub kind: TokenKind,
    pub location: Location,
}

#[derive(Clone, Debug)]
pub(crate) enum TokenKind {
    Ident(String),
    String(String),
    Int(i64),
    Float(f64),
    LParen,
    RParen,
    Comma,
    Semicolon,
    Plus,
    Minus,
    Star,
    Slash,
    Percent,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Eof,
}

impl TokenKind {
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::Ident(name) => format!("'{name}'"),
            Self::String(_) => "string literal".to_owned(),
            Self::Int(value) => format!("'{value}'"),
            Self::Float(value) => format!("'{value}'"),
            Self::LParen => "'('".to_owned(),
            Self::RParen => "')'".to_owned(),
            Self::Comma => "','".to_owned(),
            Self::Semicolon => "';'".to_owned(),
            Self::Plus => "'+'".to_owned(),
            Self::Minus => "'-'".to_owned(),
            Self::Star => "'*'".to_owned(),
            Self::Slash => "'/'".to_owned(),
            Self::Percent => "'%'".to_owned(),
            Self::Eq => "'='".to_owned(),
            Self::Ne => "'<>'".to_owned(),
            Self::Lt => "'<'".to_owned(),
            Self::Le => "'<='".to_owned(),
            Self::Gt => "'>'".to_owned(),
            Self::Ge => "'>='".to_owned(),
            Self::Eof => "end of input".to_owned(),
        }
    }
}

/// Tokenize `source`. Always returns an `Eof` token on success.
pub(crate) fn tokenize(source: &str) -> Result<Vec<Token>, SqlError> {
    Lexer {
        source,
        pos: 0,
        line: 1,
        column: 1,
    }
    .run()
}

struct Lexer<'a> {
    source: &'a str,
    pos: usize,
    line: usize,
    column: usize,
}

impl Lexer<'_> {
    fn location(&self) -> Location {
        Location::new(self.pos, self.line, self.column)
    }

    fn peek(&self) -> Option<char> {
        self.source[self.pos..].chars().next()
    }

    fn peek_next(&self) -> Option<char> {
        self.source[self.pos..].chars().nth(1)
    }

    fn bump(&mut self) -> Option<char> {
        let ch = self.peek()?;
        self.pos += ch.len_utf8();
        if ch == '\n' {
            self.line += 1;
            self.column = 1;
        } else {
            self.column += 1;
        }
        Some(ch)
    }

    fn take_if(&mut self, expected: char) -> bool {
        if self.peek() == Some(expected) {
            self.bump();
            true
        } else {
            false
        }
    }

    fn run(mut self) -> Result<Vec<Token>, SqlError> {
        let mut tokens = Vec::new();
        loop {
            self.skip_trivia();
            let location = self.location();
            let Some(ch) = self.peek() else {
                tokens.push(Token {
                    kind: TokenKind::Eof,
                    location,
                });
                return Ok(tokens);
            };
            let kind = match ch {
                '\'' => self.string_literal(location)?,
                ch if ch.is_ascii_digit() => self.number(location)?,
                ch if ch.is_alphabetic() || ch == '_' => self.identifier(),
                '(' => {
                    self.bump();
                    TokenKind::LParen
                }
                ')' => {
                    self.bump();
                    TokenKind::RParen
                }
                ',' => {
                    self.bump();
                    TokenKind::Comma
                }
                ';' => {
                    self.bump();
                    TokenKind::Semicolon
                }
                '+' => {
                    self.bump();
                    TokenKind::Plus
                }
                '-' => {
                    self.bump();
                    TokenKind::Minus
                }
                '*' => {
                    self.bump();
                    TokenKind::Star
                }
                '/' => {
                    self.bump();
                    TokenKind::Slash
                }
                '%' => {
                    self.bump();
                    TokenKind::Percent
                }
                '=' => {
                    self.bump();
                    TokenKind::Eq
                }
                '<' => {
                    self.bump();
                    if self.take_if('=') {
                        TokenKind::Le
                    } else if self.take_if('>') {
                        TokenKind::Ne
                    } else {
                        TokenKind::Lt
                    }
                }
                '>' => {
                    self.bump();
                    if self.take_if('=') {
                        TokenKind::Ge
                    } else {
                        TokenKind::Gt
                    }
                }
                '!' => {
                    self.bump();
                    if self.take_if('=') {
                        TokenKind::Ne
                    } else {
                        return Err(SqlError::new("unexpected character '!'", location));
                    }
                }
                other => {
                    return Err(SqlError::new(
                        format!("unexpected character '{other}'"),
                        location,
                    ));
                }
            };
            tokens.push(Token { kind, location });
        }
    }

    fn skip_trivia(&mut self) {
        loop {
            while self.peek().is_some_and(char::is_whitespace) {
                self.bump();
            }
            if self.peek() == Some('-') && self.peek_next() == Some('-') {
                while let Some(ch) = self.peek() {
                    if ch == '\n' {
                        break;
                    }
                    self.bump();
                }
                continue;
            }
            break;
        }
    }

    fn identifier(&mut self) -> TokenKind {
        let start = self.pos;
        while let Some(ch) = self.peek() {
            if ch.is_alphanumeric() || ch == '_' {
                self.bump();
            } else {
                break;
            }
        }
        TokenKind::Ident(self.source[start..self.pos].to_owned())
    }

    fn number(&mut self, location: Location) -> Result<TokenKind, SqlError> {
        let start = self.pos;
        while self.peek().is_some_and(|ch| ch.is_ascii_digit()) {
            self.bump();
        }
        let mut is_float = false;
        if self.peek() == Some('.') && self.peek_next().is_some_and(|ch| ch.is_ascii_digit()) {
            is_float = true;
            self.bump();
            while self.peek().is_some_and(|ch| ch.is_ascii_digit()) {
                self.bump();
            }
        }
        if matches!(self.peek(), Some('e' | 'E')) {
            let valid_exponent = match self.peek_next() {
                Some(ch) if ch.is_ascii_digit() => true,
                Some('+' | '-') => self.source[self.pos..]
                    .chars()
                    .nth(2)
                    .is_some_and(|ch| ch.is_ascii_digit()),
                _ => false,
            };
            if valid_exponent {
                is_float = true;
                self.bump();
                if matches!(self.peek(), Some('+' | '-')) {
                    self.bump();
                }
                while self.peek().is_some_and(|ch| ch.is_ascii_digit()) {
                    self.bump();
                }
            }
        }
        let text = &self.source[start..self.pos];
        if is_float {
            text.parse::<f64>().map(TokenKind::Float).map_err(|_| {
                SqlError::new(format!("invalid floating-point literal '{text}'"), location)
            })
        } else {
            text.parse::<i64>().map(TokenKind::Int).map_err(|_| {
                SqlError::new(format!("integer literal out of range: '{text}'"), location)
            })
        }
    }

    fn string_literal(&mut self, location: Location) -> Result<TokenKind, SqlError> {
        self.bump();
        let mut value = String::new();
        loop {
            match self.peek() {
                None => {
                    return Err(SqlError::new("unterminated string literal", location));
                }
                Some('\'') => {
                    self.bump();
                    if self.peek() == Some('\'') {
                        self.bump();
                        value.push('\'');
                    } else {
                        break;
                    }
                }
                Some(ch) => {
                    self.bump();
                    value.push(ch);
                }
            }
        }
        Ok(TokenKind::String(value))
    }
}
