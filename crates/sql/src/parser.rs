//! Recursive-descent parser for the v0 SQL subset.

use aggbalancer_plan::{AggregateFunc, StringFunction};

use crate::ast::{
    AggregateArg, AggregateCall, BinaryOp, CreateStream, CreateView, Expr, ExprKind, GroupItem,
    SelectExpr, SelectItem, Statement, Tumble, UnaryOp,
};
use crate::error::SqlError;
use crate::lexer::{Token, TokenKind, tokenize};
use crate::location::Location;
use crate::schema::{Column, ColumnType, Schema};

/// Parse zero or more statements separated by semicolons.
pub(crate) fn parse_source(source: &str) -> Result<Vec<Statement>, SqlError> {
    let tokens = tokenize(source)?;
    Parser { tokens, index: 0 }.parse_statements()
}

struct Parser {
    tokens: Vec<Token>,
    index: usize,
}

impl Parser {
    fn current(&self) -> &Token {
        // `tokenize` always appends `Eof`, and `advance` never moves past it.
        &self.tokens[self.index]
    }

    fn advance(&mut self) -> Token {
        let token = self.tokens[self.index].clone();
        if !matches!(token.kind, TokenKind::Eof) {
            self.index += 1;
        }
        token
    }

    fn at(&self, kind: &TokenKind) -> bool {
        std::mem::discriminant(&self.current().kind) == std::mem::discriminant(kind)
    }

    fn eat(&mut self, kind: &TokenKind) -> bool {
        if self.at(kind) {
            self.advance();
            true
        } else {
            false
        }
    }

    fn next_is_lparen(&self) -> bool {
        matches!(
            self.tokens.get(self.index + 1).map(|token| &token.kind),
            Some(TokenKind::LParen)
        )
    }

    fn check_keyword(&self, keyword: &str) -> bool {
        matches!(
            &self.current().kind,
            TokenKind::Ident(name) if name.eq_ignore_ascii_case(keyword)
        )
    }

    fn eat_keyword(&mut self, keyword: &str) -> bool {
        if self.check_keyword(keyword) {
            self.advance();
            true
        } else {
            false
        }
    }

    fn expect_keyword(&mut self, keyword: &str) -> Result<Token, SqlError> {
        if self.check_keyword(keyword) {
            Ok(self.advance())
        } else {
            Err(self.expected(keyword))
        }
    }

    fn expect_ident(&mut self) -> Result<(String, Location), SqlError> {
        let token = self.current().clone();
        match token.kind {
            TokenKind::Ident(name) => {
                self.advance();
                Ok((name, token.location))
            }
            _ => Err(SqlError::new(
                format!("expected identifier, found {}", token.kind.describe()),
                token.location,
            )),
        }
    }

    fn expected(&self, expected: &str) -> SqlError {
        let token = self.current();
        SqlError::new(
            format!("expected {expected}, found {}", token.kind.describe()),
            token.location,
        )
    }

    fn expect_kind(&mut self, kind: &TokenKind, expected: &str) -> Result<Token, SqlError> {
        if self.at(kind) {
            Ok(self.advance())
        } else {
            Err(self.expected(expected))
        }
    }

    fn parse_statements(self) -> Result<Vec<Statement>, SqlError> {
        let mut parser = self;
        let mut statements = Vec::new();
        loop {
            while parser.eat(&TokenKind::Semicolon) {}
            if matches!(parser.current().kind, TokenKind::Eof) {
                break;
            }
            let statement = parser.parse_statement()?;
            statements.push(statement);
            if !parser.at(&TokenKind::Semicolon) && !matches!(parser.current().kind, TokenKind::Eof)
            {
                let token = parser.current();
                return Err(SqlError::new(
                    format!(
                        "trailing tokens after statement; expected ';', found {}",
                        token.kind.describe()
                    ),
                    token.location,
                ));
            }
        }
        Ok(statements)
    }

    fn parse_statement(&mut self) -> Result<Statement, SqlError> {
        let location = self.current().location;
        if !self.check_keyword("CREATE") && self.index > 0 {
            let token = self.current();
            return Err(SqlError::new(
                format!(
                    "trailing tokens after statement; expected CREATE, found {}",
                    token.kind.describe()
                ),
                token.location,
            ));
        }
        self.expect_keyword("CREATE")?;
        if self.check_keyword("STREAM") {
            self.parse_create_stream(location)
        } else if self.check_keyword("VIEW") {
            self.parse_create_view(location)
        } else {
            Err(self.expected("STREAM or VIEW"))
        }
    }

    fn parse_create_stream(&mut self, location: Location) -> Result<Statement, SqlError> {
        self.expect_keyword("STREAM")?;
        let (name, _) = self.expect_ident()?;
        self.expect_kind(&TokenKind::LParen, "'('")?;
        if self.at(&TokenKind::RParen) {
            return Err(SqlError::new(
                "CREATE STREAM requires at least one column",
                self.current().location,
            ));
        }

        let mut columns = Vec::new();
        loop {
            let (column_name, column_location) = self.expect_ident()?;
            let (type_name, type_location) = self.expect_ident()?;
            let ty = ColumnType::from_keyword(&type_name).ok_or_else(|| {
                SqlError::new(format!("unknown column type '{type_name}'"), type_location)
            })?;
            columns.push(Column::new(column_name, ty, column_location));

            if self.eat(&TokenKind::Comma) {
                if self.at(&TokenKind::RParen) {
                    return Err(self.expected("column declaration"));
                }
                continue;
            }
            self.expect_kind(&TokenKind::RParen, "',' or ')'")?;
            break;
        }

        let schema = Schema::new(columns)?;
        Ok(Statement::CreateStream(CreateStream {
            location,
            name,
            schema,
        }))
    }

    fn parse_create_view(&mut self, location: Location) -> Result<Statement, SqlError> {
        self.expect_keyword("VIEW")?;
        let (name, _) = self.expect_ident()?;
        self.expect_keyword("AS")?;
        self.expect_keyword("SELECT")?;

        let select = self.parse_select_list()?;
        self.expect_keyword("FROM")?;
        let (from, from_location) = self.expect_ident()?;
        let filter = if self.eat_keyword("WHERE") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        self.expect_keyword("GROUP")?;
        self.expect_keyword("BY")?;
        let group_by = self.parse_group_list()?;

        Ok(Statement::CreateView(CreateView {
            location,
            name,
            select,
            from,
            from_location,
            filter,
            group_by,
        }))
    }

    fn parse_select_list(&mut self) -> Result<Vec<SelectItem>, SqlError> {
        let mut items = Vec::new();
        loop {
            items.push(self.parse_select_item()?);
            if self.eat(&TokenKind::Comma) {
                continue;
            }
            break;
        }
        Ok(items)
    }

    fn parse_select_item(&mut self) -> Result<SelectItem, SqlError> {
        let location = self.current().location;
        if let TokenKind::Ident(name) = &self.current().kind
            && self.next_is_lparen()
        {
            let lower = name.to_ascii_lowercase();
            if let Some(function) = aggregate_function(&lower) {
                let call = self.parse_aggregate_call(function, location)?;
                let alias = self.parse_alias()?;
                return Ok(SelectItem {
                    location,
                    expr: SelectExpr::Aggregate(call),
                    alias,
                });
            }
            if scalar_function(&lower).is_none() {
                return Err(SqlError::new(
                    format!("unknown aggregate or scalar function '{name}'"),
                    location,
                ));
            }
        }

        let expr = self.parse_expr()?;
        let alias = self.parse_alias()?;
        Ok(SelectItem {
            location,
            expr: SelectExpr::Expr(expr),
            alias,
        })
    }

    fn parse_alias(&mut self) -> Result<Option<String>, SqlError> {
        if self.eat_keyword("AS") {
            let (alias, _) = self.expect_ident()?;
            Ok(Some(alias))
        } else {
            Ok(None)
        }
    }

    fn parse_aggregate_call(
        &mut self,
        function: AggregateFunc,
        location: Location,
    ) -> Result<AggregateCall, SqlError> {
        self.advance();
        self.expect_kind(&TokenKind::LParen, "'('")?;
        let argument = if self.at(&TokenKind::Star) {
            if function != AggregateFunc::Count {
                return Err(SqlError::new(
                    format!("{} does not accept '*'", function.name()),
                    self.current().location,
                ));
            }
            self.advance();
            AggregateArg::All
        } else {
            AggregateArg::Expr(self.parse_expr()?)
        };
        self.expect_kind(&TokenKind::RParen, "')'")?;
        Ok(AggregateCall {
            location,
            function,
            argument,
        })
    }

    fn parse_group_list(&mut self) -> Result<Vec<GroupItem>, SqlError> {
        let mut items = Vec::new();
        loop {
            items.push(self.parse_group_item()?);
            if self.eat(&TokenKind::Comma) {
                continue;
            }
            break;
        }
        Ok(items)
    }

    fn parse_group_item(&mut self) -> Result<GroupItem, SqlError> {
        if self.check_keyword("TUMBLE") && self.next_is_lparen() {
            Ok(GroupItem::Tumble(self.parse_tumble()?))
        } else {
            Ok(GroupItem::Expr(self.parse_expr()?))
        }
    }

    fn parse_tumble(&mut self) -> Result<Tumble, SqlError> {
        let location = self.current().location;
        self.expect_keyword("TUMBLE")?;
        self.expect_kind(&TokenKind::LParen, "'('")?;
        let timestamp = self.parse_expr()?;
        self.expect_kind(&TokenKind::Comma, "','")?;
        self.expect_keyword("INTERVAL")?;

        let token = self.current().clone();
        let count = match &token.kind {
            TokenKind::String(text) => text.trim().parse::<i64>().map_err(|_| {
                SqlError::new(
                    "INTERVAL requires an integer string literal".to_owned(),
                    token.location,
                )
            })?,
            _ => return Err(self.expected("string literal after INTERVAL")),
        };
        if count <= 0 {
            return Err(SqlError::new("INTERVAL must be positive", token.location));
        }
        self.advance();

        let (unit_name, unit_location) = self.expect_ident()?;
        let unit_ms = if unit_name.eq_ignore_ascii_case("SECOND") {
            1_000
        } else if unit_name.eq_ignore_ascii_case("MINUTE") {
            60_000
        } else if unit_name.eq_ignore_ascii_case("HOUR") {
            3_600_000
        } else if unit_name.eq_ignore_ascii_case("DAY") {
            86_400_000
        } else {
            return Err(SqlError::new(
                format!("unknown INTERVAL unit '{unit_name}'"),
                unit_location,
            ));
        };
        let size_ms = count
            .checked_mul(unit_ms)
            .ok_or_else(|| SqlError::new("INTERVAL size overflows milliseconds", token.location))?;
        self.expect_kind(&TokenKind::RParen, "')'")?;

        Ok(Tumble {
            location,
            timestamp,
            size_ms,
        })
    }

    fn parse_expr(&mut self) -> Result<Expr, SqlError> {
        self.parse_or()
    }

    fn parse_or(&mut self) -> Result<Expr, SqlError> {
        let mut left = self.parse_and()?;
        while self.check_keyword("OR") {
            let location = self.current().location;
            self.advance();
            let right = self.parse_and()?;
            left = Expr::new(
                location,
                ExprKind::Binary {
                    op: BinaryOp::Or,
                    left: Box::new(left),
                    right: Box::new(right),
                },
            );
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Expr, SqlError> {
        let mut left = self.parse_not()?;
        while self.check_keyword("AND") {
            let location = self.current().location;
            self.advance();
            let right = self.parse_not()?;
            left = Expr::new(
                location,
                ExprKind::Binary {
                    op: BinaryOp::And,
                    left: Box::new(left),
                    right: Box::new(right),
                },
            );
        }
        Ok(left)
    }

    fn parse_not(&mut self) -> Result<Expr, SqlError> {
        if self.check_keyword("NOT") {
            let location = self.current().location;
            self.advance();
            let operand = self.parse_not()?;
            Ok(Expr::new(
                location,
                ExprKind::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(operand),
                },
            ))
        } else {
            self.parse_comparison()
        }
    }

    fn parse_comparison(&mut self) -> Result<Expr, SqlError> {
        let left = self.parse_additive()?;
        let operator = match self.current().kind {
            TokenKind::Eq => Some(BinaryOp::Eq),
            TokenKind::Ne => Some(BinaryOp::Ne),
            TokenKind::Lt => Some(BinaryOp::Lt),
            TokenKind::Le => Some(BinaryOp::Le),
            TokenKind::Gt => Some(BinaryOp::Gt),
            TokenKind::Ge => Some(BinaryOp::Ge),
            _ => None,
        };
        let Some(op) = operator else {
            return Ok(left);
        };
        let location = self.current().location;
        self.advance();
        let right = self.parse_additive()?;
        Ok(Expr::new(
            location,
            ExprKind::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            },
        ))
    }

    fn parse_additive(&mut self) -> Result<Expr, SqlError> {
        let mut left = self.parse_multiplicative()?;
        loop {
            let op = match self.current().kind {
                TokenKind::Plus => BinaryOp::Add,
                TokenKind::Minus => BinaryOp::Sub,
                _ => break,
            };
            let location = self.current().location;
            self.advance();
            let right = self.parse_multiplicative()?;
            left = Expr::new(
                location,
                ExprKind::Binary {
                    op,
                    left: Box::new(left),
                    right: Box::new(right),
                },
            );
        }
        Ok(left)
    }

    fn parse_multiplicative(&mut self) -> Result<Expr, SqlError> {
        let mut left = self.parse_unary()?;
        loop {
            let op = match self.current().kind {
                TokenKind::Star => BinaryOp::Mul,
                TokenKind::Slash => BinaryOp::Div,
                TokenKind::Percent => BinaryOp::Mod,
                _ => break,
            };
            let location = self.current().location;
            self.advance();
            let right = self.parse_unary()?;
            left = Expr::new(
                location,
                ExprKind::Binary {
                    op,
                    left: Box::new(left),
                    right: Box::new(right),
                },
            );
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> Result<Expr, SqlError> {
        if self.at(&TokenKind::Minus) {
            let location = self.current().location;
            self.advance();
            let operand = self.parse_unary()?;
            Ok(Expr::new(
                location,
                ExprKind::Unary {
                    op: UnaryOp::Neg,
                    expr: Box::new(operand),
                },
            ))
        } else {
            self.parse_primary()
        }
    }

    fn parse_primary(&mut self) -> Result<Expr, SqlError> {
        let token = self.current().clone();
        match token.kind {
            TokenKind::Int(value) => {
                self.advance();
                Ok(Expr::new(token.location, ExprKind::Int(value)))
            }
            TokenKind::Float(value) => {
                self.advance();
                Ok(Expr::new(token.location, ExprKind::Float(value)))
            }
            TokenKind::String(value) => {
                self.advance();
                Ok(Expr::new(token.location, ExprKind::String(value)))
            }
            TokenKind::LParen => {
                self.advance();
                let expr = self.parse_expr()?;
                self.expect_kind(&TokenKind::RParen, "')'")?;
                Ok(expr)
            }
            TokenKind::Ident(name) => {
                if name.eq_ignore_ascii_case("TRUE") {
                    self.advance();
                    return Ok(Expr::new(token.location, ExprKind::Bool(true)));
                }
                if name.eq_ignore_ascii_case("FALSE") {
                    self.advance();
                    return Ok(Expr::new(token.location, ExprKind::Bool(false)));
                }
                if name.eq_ignore_ascii_case("NULL") {
                    self.advance();
                    return Ok(Expr::new(token.location, ExprKind::Null));
                }
                if name.eq_ignore_ascii_case("CASE") {
                    return self.parse_case();
                }
                if self.next_is_lparen() {
                    let lower = name.to_ascii_lowercase();
                    if let Some(function) = scalar_function(&lower) {
                        return self.parse_scalar_function(function, token.location);
                    }
                    if aggregate_function(&lower).is_some() {
                        return Err(SqlError::new(
                            format!("aggregate function '{name}' is only allowed as a select item"),
                            token.location,
                        ));
                    }
                    return Err(SqlError::new(
                        format!("unknown function '{name}'"),
                        token.location,
                    ));
                }
                self.advance();
                Ok(Expr::new(token.location, ExprKind::Column(name)))
            }
            _ => Err(self.expected("expression")),
        }
    }

    fn parse_case(&mut self) -> Result<Expr, SqlError> {
        let location = self.current().location;
        self.expect_keyword("CASE")?;
        let operand = if self.check_keyword("WHEN") {
            None
        } else {
            Some(Box::new(self.parse_expr()?))
        };
        let mut branches = Vec::new();
        while self.eat_keyword("WHEN") {
            let when = self.parse_expr()?;
            self.expect_keyword("THEN")?;
            let then = self.parse_expr()?;
            branches.push((when, then));
        }
        if branches.is_empty() {
            return Err(SqlError::new(
                "CASE requires at least one WHEN branch",
                self.current().location,
            ));
        }
        let otherwise = if self.eat_keyword("ELSE") {
            Some(Box::new(self.parse_expr()?))
        } else {
            None
        };
        self.expect_keyword("END")?;
        Ok(Expr::new(
            location,
            ExprKind::Case {
                operand,
                branches,
                otherwise,
            },
        ))
    }

    fn parse_scalar_function(
        &mut self,
        function: StringFunction,
        location: Location,
    ) -> Result<Expr, SqlError> {
        self.advance();
        self.expect_kind(&TokenKind::LParen, "'('")?;
        let mut args = Vec::new();
        if !self.at(&TokenKind::RParen) {
            loop {
                args.push(self.parse_expr()?);
                if self.eat(&TokenKind::Comma) {
                    continue;
                }
                break;
            }
        }
        self.expect_kind(&TokenKind::RParen, "')'")?;
        Ok(Expr::new(location, ExprKind::Function { function, args }))
    }
}

fn aggregate_function(name: &str) -> Option<AggregateFunc> {
    match name {
        "count" => Some(AggregateFunc::Count),
        "sum" => Some(AggregateFunc::Sum),
        "min" => Some(AggregateFunc::Min),
        "max" => Some(AggregateFunc::Max),
        "avg" => Some(AggregateFunc::Avg),
        _ => None,
    }
}

fn scalar_function(name: &str) -> Option<StringFunction> {
    match name {
        "lower" => Some(StringFunction::Lower),
        "upper" => Some(StringFunction::Upper),
        "length" => Some(StringFunction::Length),
        "concat" => Some(StringFunction::Concat),
        _ => None,
    }
}
