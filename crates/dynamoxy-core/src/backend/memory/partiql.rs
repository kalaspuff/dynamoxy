//! A PartiQL subset for the in-memory backend: the statements applications use with DynamoDB.
//!
//! ```text
//! SELECT * | path, ... FROM "table"["index"] [WHERE condition] [ORDER BY key [ASC|DESC], ...]
//! INSERT INTO "table" VALUE {'attr': value, ...}
//! UPDATE "table" SET path = value [, ...] [REMOVE path [, ...]] WHERE key = value [AND ...] [RETURNING ALL NEW *|ALL OLD *]
//! DELETE FROM "table" WHERE key = value [AND ...] [RETURNING ALL OLD *]
//! ```
//!
//! Values: `?` parameters, `'strings'`, numbers, `TRUE`, `FALSE`, `NULL`, `[lists]`, `{'maps': ...}`,
//! `<<sets>>`. Conditions: `= <> != < <= > >=`, `BETWEEN`, `IN [...]`, `IS [NOT] MISSING`,
//! `IS [NOT] NULL`, `AND`, `OR`, `NOT`, `begins_with`, `contains`, `attribute_type`, `size`.
//! `SET` values: `value`, `path + value`, `path - value`, `list_append(path, value)`,
//! `set_add(path, <<...>>)`, `set_delete(path, <<...>>)`.
//!
//! WHERE conditions become the same [`Condition`] AST as expressions, so evaluation matches.
//!
//! `ORDER BY` follows DynamoDB, which runs such a SELECT as one query per partition key value:
//! the WHERE clause must name the partition key values (`=` or `IN`, joined by `AND`, or `OR`s of
//! them), the keys are the partition and sort key of the table or index, and with more than one
//! partition key value the partition key must be one of them. Results are ordered by partition
//! key value, then by sort key, each in the direction of its first `ORDER BY` key (ascending by
//! default), and pages continue in that order.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::ops::Bound;

use super::items::{Failure, Prepared, apply, prepare_delete, prepare_put, prepare_update};
use super::table::{CapacityMeter, Index, KeyInfo, PageRead, StoredKey, Table, read_units};
use super::{State, table_not_found};
use crate::error::{CancellationReason, Error, Result, ServiceError};
use crate::expr::{
    Comparator, Condition, Operand, Path, PathElement, SetValue, UpdateExpression, UpdateOperand, condition_paths,
    evaluate, is_idempotent, project, validate_update,
};
use crate::types::{
    BatchExecuteStatementInput, BatchExecuteStatementOutput, BatchStatementError, BatchStatementResponse,
    ExecuteStatementInput, ExecuteStatementOutput, ExecuteTransactionInput, ExecuteTransactionOutput,
    ParameterizedStatement, ReturnValuesOnConditionCheckFailure,
};
use crate::value::{AttributeValue, Item, Number, item_size};

fn invalid(message: impl Into<String>) -> Error {
    Error::validation_exception(message)
}

fn syntax(near: &str) -> Error {
    invalid(format!("Statement wasn't well formed, can't be processed: unexpected token near '{near}'"))
}

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Word(String),
    Quoted(String),
    Str(String),
    Number(String),
    Param,
    Symbol(&'static str),
}

/// Words after which a `-` directly followed by a digit starts a negative number literal
/// (`BETWEEN -5 AND 5`, `x = 1 OR -3 = n`), as after an operator.
const BEFORE_OPERAND: [&str; 7] = ["AND", "OR", "NOT", "BETWEEN", "IN", "WHERE", "VALUE"];

/// Where a token is in its statement: its first and its last character (exclusive).
type Span = (usize, usize);

/// The tokens of a statement and where each is.
fn lex(text: &str) -> Result<(Vec<Token>, Vec<Span>)> {
    let chars: Vec<char> = text.chars().collect();
    let mut tokens = Vec::new();
    let mut spans = Vec::new();
    let mut index = 0;
    while index < chars.len() {
        let c = chars[index];
        let start = index;
        // Records where the token just pushed is.
        let close = |tokens: &Vec<Token>, spans: &mut Vec<Span>, end: usize| {
            if spans.len() < tokens.len() {
                spans.push((start, end));
            }
        };
        if c.is_whitespace() {
            index += 1;
            continue;
        }
        let two: String = chars[index..(index + 2).min(chars.len())].iter().collect();
        if let Some(symbol) = ["<<", ">>", "<>", "!=", "<=", ">="].into_iter().find(|symbol| *symbol == two) {
            tokens.push(Token::Symbol(symbol));
            index += 2;
            close(&tokens, &mut spans, index);
            continue;
        }
        if let Some(symbol) = ["(", ")", "[", "]", "{", "}", ",", ".", ":", "*", "=", "<", ">", "+", "-"]
            .into_iter()
            .find(|symbol| symbol.starts_with(c))
        {
            // A sign directly followed by a digit after an operator is part of a number literal.
            let negative_number = c == '-'
                && chars.get(index + 1).is_some_and(char::is_ascii_digit)
                && match tokens.last() {
                    Some(Token::Word(word)) => BEFORE_OPERAND.iter().any(|keyword| word.eq_ignore_ascii_case(keyword)),
                    Some(Token::Quoted(_) | Token::Number(_) | Token::Str(_) | Token::Param) => false,
                    Some(Token::Symbol(")" | "]")) => false,
                    _ => true,
                };
            if !negative_number {
                tokens.push(Token::Symbol(symbol));
                index += 1;
                close(&tokens, &mut spans, index);
                continue;
            }
        }
        match c {
            '?' => {
                tokens.push(Token::Param);
                index += 1;
                close(&tokens, &mut spans, index);
            }
            '\'' | '"' => {
                let mut value = String::new();
                index += 1;
                loop {
                    match chars.get(index) {
                        None => {
                            return Err(invalid(
                                "Statement wasn't well formed, can't be processed: unterminated literal",
                            ));
                        }
                        Some(&quote) if quote == c => {
                            if chars.get(index + 1) == Some(&c) {
                                value.push(c);
                                index += 2;
                            } else {
                                index += 1;
                                break;
                            }
                        }
                        Some(&other) => {
                            value.push(other);
                            index += 1;
                        }
                    }
                }
                tokens.push(if c == '\'' { Token::Str(value) } else { Token::Quoted(value) });
                close(&tokens, &mut spans, index);
            }
            _ if c.is_ascii_digit() || c == '-' => {
                let start = index;
                index += 1;
                while index < chars.len()
                    && (chars[index].is_ascii_alphanumeric()
                        || chars[index] == '.'
                        || ((chars[index] == '-' || chars[index] == '+') && matches!(chars[index - 1], 'e' | 'E')))
                {
                    index += 1;
                }
                tokens.push(Token::Number(chars[start..index].iter().collect()));
                close(&tokens, &mut spans, index);
            }
            _ if c.is_alphanumeric() || c == '_' => {
                let start = index;
                while index < chars.len() && (chars[index].is_alphanumeric() || chars[index] == '_') {
                    index += 1;
                }
                tokens.push(Token::Word(chars[start..index].iter().collect()));
                close(&tokens, &mut spans, index);
            }
            other => return Err(syntax(&other.to_string())),
        }
    }
    Ok((tokens, spans))
}

/// DynamoDB's `line:column:length` of the characters `start..end` of a statement (1-based).
fn location(text: &[char], (start, end): Span) -> String {
    let line = text[..start].iter().filter(|c| **c == '\n').count() + 1;
    let column = start - text[..start].iter().rposition(|c| *c == '\n').map_or(0, |newline| newline + 1) + 1;
    format!("{line}:{column}:{}", end - start)
}

/// Which attributes an `UPDATE` / `DELETE` returns.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Returning {
    None,
    AllOld,
    AllNew,
}

/// One key of an `ORDER BY` clause.
#[derive(Debug)]
struct OrderKey {
    name: String,
    descending: bool,
}

#[derive(Debug)]
enum Statement {
    Select {
        table: String,
        index: Option<String>,
        projection: Option<Vec<Path>>,
        condition: Option<Condition>,
        order: Vec<OrderKey>,
    },
    Insert {
        table: String,
        item: Item,
    },
    Update {
        table: String,
        update: UpdateExpression,
        condition: Condition,
        returning: Returning,
    },
    Delete {
        table: String,
        condition: Condition,
        returning: Returning,
    },
}

impl Statement {
    fn table(&self) -> &str {
        match self {
            Self::Select { table, .. }
            | Self::Insert { table, .. }
            | Self::Update { table, .. }
            | Self::Delete { table, .. } => table,
        }
    }

    fn is_read(&self) -> bool {
        matches!(self, Self::Select { .. })
    }
}

/// How deep parentheses, `NOT` and the brackets of values may nest. Values hold at most 32
/// levels and conditions this deep are contrived; the parser refuses deeper statements before its
/// recursion could exhaust the stack of the thread it runs on (2 MiB for runtime threads, and
/// statements are parsed on every backend, see [`effect`]), which would kill the process.
const MAX_NESTING: usize = 100;

struct Parser<'a> {
    tokens: Vec<Token>,
    /// Where each token is in `text` (see [`location`]).
    spans: Vec<Span>,
    text: Vec<char>,
    position: usize,
    parameters: &'a [AttributeValue],
    next_parameter: usize,
    /// How many parentheses, `NOT`s and value brackets enclose the current position.
    depth: usize,
}

impl Parser<'_> {
    /// Runs `parse` one nesting level deeper (see [`MAX_NESTING`]).
    fn nested<T>(&mut self, parse: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        if self.depth == MAX_NESTING {
            return Err(invalid(format!(
                "Statement wasn't well formed, can't be processed: it nests more than {MAX_NESTING} levels deep"
            )));
        }
        self.depth += 1;
        let parsed = parse(self);
        self.depth -= 1;
        parsed
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.position)
    }

    /// DynamoDB's `line:column:length` of the token at `position`.
    fn at(&self, position: usize) -> String {
        self.spans.get(position).map_or_else(String::new, |span| location(&self.text, *span))
    }

    fn next(&mut self) -> Option<Token> {
        let token = self.tokens.get(self.position).cloned();
        self.position += usize::from(token.is_some());
        token
    }

    fn error(&self) -> Error {
        match self.peek() {
            Some(Token::Word(word) | Token::Quoted(word) | Token::Str(word) | Token::Number(word)) => syntax(word),
            Some(Token::Symbol(symbol)) => syntax(symbol),
            Some(Token::Param) => syntax("?"),
            None => syntax("<EOF>"),
        }
    }

    fn at_keyword(&self, keyword: &str) -> bool {
        matches!(self.peek(), Some(Token::Word(word)) if word.eq_ignore_ascii_case(keyword))
    }

    fn keyword(&mut self, keyword: &str) -> Result<()> {
        if self.at_keyword(keyword) {
            self.position += 1;
            Ok(())
        } else {
            Err(self.error())
        }
    }

    fn symbol(&mut self, symbol: &'static str) -> Result<()> {
        if self.peek() == Some(&Token::Symbol(symbol)) {
            self.position += 1;
            Ok(())
        } else {
            Err(self.error())
        }
    }

    fn at_symbol(&self, symbol: &str) -> bool {
        matches!(self.peek(), Some(Token::Symbol(found)) if *found == symbol)
    }

    fn identifier(&mut self) -> Result<String> {
        match self.next() {
            Some(Token::Word(word) | Token::Quoted(word)) => Ok(word),
            _ => {
                self.position = self.position.saturating_sub(1);
                Err(self.error())
            }
        }
    }

    fn table_ref(&mut self) -> Result<(String, Option<String>)> {
        let table = self.identifier()?;
        let index = if self.at_symbol(".") {
            self.position += 1;
            Some(self.identifier()?)
        } else {
            None
        };
        Ok((table, index))
    }

    fn path(&mut self) -> Result<Path> {
        let mut elements = vec![PathElement::Name(self.identifier()?)];
        loop {
            if self.at_symbol(".") {
                self.position += 1;
                elements.push(PathElement::Name(self.identifier()?));
            } else if self.at_symbol("[") {
                self.position += 1;
                match self.next() {
                    Some(Token::Number(digits)) => {
                        elements.push(PathElement::Index(digits.parse().map_err(|_| syntax(&digits))?));
                    }
                    Some(Token::Str(name)) => elements.push(PathElement::Name(name)),
                    _ => return Err(self.error()),
                }
                self.symbol("]")?;
            } else {
                return Ok(Path(elements));
            }
        }
    }

    fn parameter(&mut self) -> Result<AttributeValue> {
        let value = self
            .parameters
            .get(self.next_parameter)
            .cloned()
            .ok_or_else(|| invalid("Number of parameters in request and statement don't match."))?;
        self.next_parameter += 1;
        Ok(value)
    }

    fn literal(&mut self) -> Result<AttributeValue> {
        match self.next() {
            Some(Token::Param) => self.parameter(),
            Some(Token::Str(text)) => Ok(AttributeValue::S(text)),
            Some(Token::Number(text)) => {
                Number::parse(&text).map(AttributeValue::N).map_err(|error| invalid(error.to_string()))
            }
            Some(Token::Word(word)) if word.eq_ignore_ascii_case("true") => Ok(AttributeValue::Bool(true)),
            Some(Token::Word(word)) if word.eq_ignore_ascii_case("false") => Ok(AttributeValue::Bool(false)),
            Some(Token::Word(word)) if word.eq_ignore_ascii_case("null") => Ok(AttributeValue::Null),
            Some(Token::Symbol("[")) => self.nested(|parser| {
                let mut values = Vec::new();
                while !parser.at_symbol("]") {
                    values.push(parser.literal()?);
                    if !parser.at_symbol("]") {
                        parser.symbol(",")?;
                    }
                }
                parser.symbol("]")?;
                Ok(AttributeValue::L(values))
            }),
            Some(Token::Symbol("{")) => self.nested(|parser| {
                let mut map = Item::new();
                while !parser.at_symbol("}") {
                    let key = match parser.next() {
                        Some(Token::Str(key) | Token::Quoted(key)) => key,
                        _ => return Err(parser.error()),
                    };
                    parser.symbol(":")?;
                    map.insert(key, parser.literal()?);
                    if !parser.at_symbol("}") {
                        parser.symbol(",")?;
                    }
                }
                parser.symbol("}")?;
                Ok(AttributeValue::M(map))
            }),
            Some(Token::Symbol("<<")) => self.nested(|parser| {
                let mut values = Vec::new();
                while !parser.at_symbol(">>") {
                    values.push(parser.literal()?);
                    if !parser.at_symbol(">>") {
                        parser.symbol(",")?;
                    }
                }
                parser.symbol(">>")?;
                set_value(values)
            }),
            _ => {
                self.position = self.position.saturating_sub(1);
                Err(self.error())
            }
        }
    }

    fn is_value_start(&self) -> bool {
        match self.peek() {
            Some(Token::Param | Token::Str(_) | Token::Number(_)) => true,
            Some(Token::Symbol(symbol)) => matches!(*symbol, "[" | "{" | "<<"),
            Some(Token::Word(word)) => {
                ["true", "false", "null"].iter().any(|literal| word.eq_ignore_ascii_case(literal))
            }
            _ => false,
        }
    }

    fn operand(&mut self) -> Result<Operand> {
        if self.is_value_start() {
            return Ok(Operand::Value(self.literal()?));
        }
        if matches!(self.peek(), Some(Token::Word(word)) if word.eq_ignore_ascii_case("size"))
            && self.tokens.get(self.position + 1) == Some(&Token::Symbol("("))
        {
            self.position += 2;
            let path = self.path()?;
            self.symbol(")")?;
            return Ok(Operand::Size(path));
        }
        Ok(Operand::Path(self.path()?))
    }

    fn condition(&mut self) -> Result<Condition> {
        let mut left = self.and_condition()?;
        while self.at_keyword("OR") {
            self.position += 1;
            left = Condition::Or(Box::new(left), Box::new(self.and_condition()?));
        }
        Ok(left)
    }

    fn and_condition(&mut self) -> Result<Condition> {
        let mut left = self.not_condition()?;
        while self.at_keyword("AND") {
            self.position += 1;
            left = Condition::And(Box::new(left), Box::new(self.not_condition()?));
        }
        Ok(left)
    }

    fn not_condition(&mut self) -> Result<Condition> {
        if self.at_keyword("NOT") {
            self.position += 1;
            return self.nested(|parser| Ok(Condition::Not(Box::new(parser.not_condition()?))));
        }
        // Parentheses are handled here rather than in `primary`, whose large frame then stays off
        // the stack of nested conditions.
        if self.at_symbol("(") {
            self.position += 1;
            let inner = self.nested(Self::condition)?;
            self.symbol(")")?;
            return Ok(inner);
        }
        self.primary()
    }

    fn primary(&mut self) -> Result<Condition> {
        if let Some(Token::Word(name)) = self.peek().cloned()
            && self.tokens.get(self.position + 1) == Some(&Token::Symbol("("))
            && !name.eq_ignore_ascii_case("size")
        {
            let lower = name.to_ascii_lowercase();
            // DynamoDB's PartiQL has no `exists()`: `attribute_exists(path)` it has.
            if !["begins_with", "contains", "attribute_type", "attribute_exists", "attribute_not_exists"]
                .contains(&lower.as_str())
            {
                return Err(invalid(format!("Unrecognized function: {lower} at {}", self.at(self.position))));
            }
            self.position += 2;
            let path = self.path()?;
            let condition = if lower == "attribute_exists" {
                Condition::AttributeExists(path)
            } else if lower == "attribute_not_exists" {
                Condition::AttributeNotExists(path)
            } else {
                self.symbol(",")?;
                let argument = Operand::Value(self.literal()?);
                match lower.as_str() {
                    "begins_with" => Condition::BeginsWith(path, argument),
                    "contains" => Condition::Contains(path, argument),
                    _ => Condition::AttributeType(path, argument),
                }
            };
            self.symbol(")")?;
            return Ok(condition);
        }
        let left = self.operand()?;
        if self.at_keyword("IS") {
            self.position += 1;
            let negated = self.at_keyword("NOT");
            if negated {
                self.position += 1;
            }
            let Operand::Path(path) = left else { return Err(self.error()) };
            let condition = if self.at_keyword("MISSING") {
                self.position += 1;
                Condition::AttributeNotExists(path)
            } else if self.at_keyword("NULL") {
                self.position += 1;
                Condition::AttributeType(path, Operand::Value(AttributeValue::s("NULL")))
            } else {
                return Err(self.error());
            };
            return Ok(if negated { Condition::Not(Box::new(condition)) } else { condition });
        }
        if self.at_keyword("BETWEEN") {
            self.position += 1;
            let low = self.operand()?;
            self.keyword("AND")?;
            let high = self.operand()?;
            return Ok(Condition::Between(left, low, high));
        }
        if self.at_keyword("IN") {
            self.position += 1;
            let close = if self.at_symbol("[") { "]" } else { ")" };
            self.position += 1;
            let mut candidates = Vec::new();
            while !self.at_symbol(close) {
                candidates.push(self.operand()?);
                if !self.at_symbol(close) {
                    self.symbol(",")?;
                }
            }
            self.position += 1;
            return Ok(Condition::In(left, candidates));
        }
        let comparator = match self.next() {
            Some(Token::Symbol("=")) => Comparator::Eq,
            Some(Token::Symbol("<>" | "!=")) => Comparator::Ne,
            Some(Token::Symbol("<")) => Comparator::Lt,
            Some(Token::Symbol("<=")) => Comparator::Le,
            Some(Token::Symbol(">")) => Comparator::Gt,
            Some(Token::Symbol(">=")) => Comparator::Ge,
            _ => {
                self.position = self.position.saturating_sub(1);
                return Err(self.error());
            }
        };
        Ok(Condition::Compare(left, comparator, self.operand()?))
    }

    fn update_operand(&mut self) -> Result<UpdateOperand> {
        if self.is_value_start() {
            return Ok(UpdateOperand::Value(self.literal()?));
        }
        Ok(UpdateOperand::Path(self.path()?))
    }

    fn returning(&mut self) -> Result<Returning> {
        if !self.at_keyword("RETURNING") {
            return Ok(Returning::None);
        }
        self.position += 1;
        self.keyword("ALL")?;
        let returning = if self.at_keyword("OLD") {
            Returning::AllOld
        } else if self.at_keyword("NEW") {
            Returning::AllNew
        } else {
            return Err(self.error());
        };
        self.position += 1;
        if !self.at_symbol("*") {
            return Err(self.error());
        }
        self.position += 1;
        Ok(returning)
    }

    fn statement(&mut self) -> Result<Statement> {
        let statement = if self.at_keyword("SELECT") {
            self.position += 1;
            let projection = if self.at_symbol("*") {
                self.position += 1;
                None
            } else {
                let mut paths = vec![self.path()?];
                while self.at_symbol(",") {
                    self.position += 1;
                    paths.push(self.path()?);
                }
                Some(paths)
            };
            self.keyword("FROM")?;
            let (table, index) = self.table_ref()?;
            let condition = if self.at_keyword("WHERE") {
                self.position += 1;
                Some(self.condition()?)
            } else {
                None
            };
            let mut order = Vec::new();
            if self.at_keyword("ORDER") {
                self.position += 1;
                self.keyword("BY")?;
                order.push(self.order_key()?);
                while self.at_symbol(",") {
                    self.position += 1;
                    order.push(self.order_key()?);
                }
            }
            Statement::Select { table, index, projection, condition, order }
        } else if self.at_keyword("INSERT") {
            self.position += 1;
            self.keyword("INTO")?;
            let (table, index) = self.table_ref()?;
            if index.is_some() {
                return Err(invalid(
                    "FROM clause may only contain a single table name in data manipulation statements",
                ));
            }
            self.keyword("VALUE")?;
            let AttributeValue::M(item) = self.literal()? else {
                return Err(invalid("Unsupported operation: Inserting a value that is not a tuple is not supported"));
            };
            Statement::Insert { table, item }
        } else if self.at_keyword("UPDATE") {
            self.position += 1;
            let (table, index) = self.table_ref()?;
            if index.is_some() {
                return Err(invalid("This operation is not supported on an index"));
            }
            let mut update = UpdateExpression::default();
            if !self.at_keyword("SET") && !self.at_keyword("REMOVE") {
                return Err(invalid(
                    "Statement wasn't well formed, can't be processed: UPDATE requires at least one SET or REMOVE clause",
                ));
            }
            loop {
                if self.at_keyword("SET") {
                    self.position += 1;
                    let path = self.path()?;
                    self.symbol("=")?;
                    self.set_value(path, &mut update)?;
                } else if self.at_keyword("REMOVE") {
                    self.position += 1;
                    update.remove.push(self.path()?);
                } else if self.at_symbol(",") {
                    self.position += 1;
                    // A comma continues the previous clause: `SET a = 1, b = 2`.
                    if matches!(self.peek(), Some(Token::Word(_) | Token::Quoted(_)))
                        && !self.at_keyword("SET")
                        && !self.at_keyword("REMOVE")
                    {
                        let path = self.path()?;
                        if self.at_symbol("=") {
                            self.position += 1;
                            self.set_value(path, &mut update)?;
                        } else {
                            update.remove.push(path);
                        }
                    }
                } else {
                    break;
                }
            }
            self.keyword("WHERE")?;
            let condition = self.condition()?;
            let returning = self.returning()?;
            Statement::Update { table, update, condition, returning }
        } else if self.at_keyword("DELETE") {
            self.position += 1;
            self.keyword("FROM")?;
            let (table, index) = self.table_ref()?;
            if index.is_some() {
                return Err(invalid("This operation is not supported on an index"));
            }
            self.keyword("WHERE")?;
            let condition = self.condition()?;
            let returning = self.returning()?;
            if returning == Returning::AllNew {
                return Err(invalid(
                    "Invalid returning clause: RETURNING ALL NEW *. Only RETURNING ALL OLD * is allowed in DELETE statements.",
                ));
            }
            Statement::Delete { table, condition, returning }
        } else {
            return Err(self.error());
        };
        if self.position < self.tokens.len() {
            return Err(self.error());
        }
        if self.next_parameter != self.parameters.len() {
            return Err(invalid("Number of parameters in request and statement don't match."));
        }
        Ok(statement)
    }

    fn order_key(&mut self) -> Result<OrderKey> {
        let path = self.path()?;
        let [PathElement::Name(name)] = path.0.as_slice() else {
            return Err(invalid("Argument to ORDER BY must be of type VariableReference. Type: PATH"));
        };
        let name = name.clone();
        let descending = self.at_keyword("DESC");
        if descending || self.at_keyword("ASC") {
            self.position += 1;
        }
        Ok(OrderKey { name, descending })
    }

    /// `SET path = set_add(path, <<...>>)` (or `set_delete`), refused as DynamoDB refuses it:
    /// two arguments, the first the assigned path, the second a set. Captured against DynamoDB
    /// by dynoxide-rs (`tests/partiql_set_functions.rs`).
    fn set_function(&mut self, path: Path, name: &str, update: &mut UpdateExpression) -> Result<()> {
        let function = self.position;
        let upper = name.to_ascii_uppercase();
        self.position += 2;
        let mut arguments = Vec::new();
        while !self.at_symbol(")") {
            arguments.push((self.position, self.update_operand()?));
            if !self.at_symbol(")") {
                self.symbol(",")?;
            }
        }
        self.symbol(")")?;
        let [(first_at, first), (_, second)] = <[_; 2]>::try_from(arguments)
            .map_err(|_| invalid(format!("{upper} must have exactly two arguments at {}", self.at(function))))?;
        if first != UpdateOperand::Path(path.clone()) {
            return Err(invalid(format!(
                "The first argument to {upper} must equal the assignment value at {}",
                self.at(function)
            )));
        }
        let UpdateOperand::Value(value @ (AttributeValue::Ss(_) | AttributeValue::Ns(_) | AttributeValue::Bs(_))) =
            second
        else {
            return Err(invalid(format!(
                "The second argument to {upper} must be a value with type SET at {}",
                self.at(first_at)
            )));
        };
        if name == "set_add" {
            update.add.push((path, value))
        } else {
            update.delete.push((path, value))
        }
        Ok(())
    }

    fn set_value(&mut self, path: Path, update: &mut UpdateExpression) -> Result<()> {
        if let Some(Token::Word(name)) = self.peek().cloned()
            && self.tokens.get(self.position + 1) == Some(&Token::Symbol("("))
        {
            let lower = name.to_ascii_lowercase();
            if lower == "set_add" || lower == "set_delete" {
                return self.set_function(path, &lower, update);
            }
            if ["list_append", "if_not_exists"].contains(&lower.as_str()) {
                self.position += 2;
                let first = self.update_operand()?;
                self.symbol(",")?;
                let second = self.update_operand()?;
                self.symbol(")")?;
                match (lower.as_str(), second) {
                    ("list_append", second) => {
                        update.set.push((
                            path,
                            SetValue::Operand(UpdateOperand::ListAppend(Box::new(first), Box::new(second))),
                        ));
                    }
                    ("if_not_exists", second) => {
                        let UpdateOperand::Path(existing) = first else { return Err(self.error()) };
                        update
                            .set
                            .push((path, SetValue::Operand(UpdateOperand::IfNotExists(existing, Box::new(second)))));
                    }
                    _ => return Err(self.error()),
                }
                return Ok(());
            }
        }
        let left = self.update_operand()?;
        let value = if self.at_symbol("+") {
            self.position += 1;
            SetValue::Plus(left, self.update_operand()?)
        } else if self.at_symbol("-") {
            self.position += 1;
            SetValue::Minus(left, self.update_operand()?)
        } else {
            SetValue::Operand(left)
        };
        update.set.push((path, value));
        Ok(())
    }
}

fn set_value(values: Vec<AttributeValue>) -> Result<AttributeValue> {
    let mut strings = Vec::new();
    let mut numbers = Vec::new();
    let mut binaries = Vec::new();
    for value in values {
        match value {
            AttributeValue::S(text) => strings.push(text),
            AttributeValue::N(number) => numbers.push(number),
            AttributeValue::B(bytes) => binaries.push(bytes),
            _ => return Err(invalid("Unsupported type: sets may only contain strings, numbers or binaries")),
        }
    }
    match (strings.is_empty(), numbers.is_empty(), binaries.is_empty()) {
        (false, true, true) => Ok(AttributeValue::Ss(strings)),
        (true, false, true) => Ok(AttributeValue::Ns(numbers)),
        (true, true, false) => Ok(AttributeValue::Bs(binaries)),
        _ => Err(invalid("A set must be non-empty and contain values of a single type")),
    }
}

/// DynamoDB's limit on the length of a statement. It also bounds the conditions that `AND` and
/// `OR` chain into nested trees without nesting (dropping and evaluating them recurses).
const MAX_STATEMENT_LENGTH: usize = 8192;

fn parse(statement: &str, parameters: &[AttributeValue]) -> Result<Statement> {
    // The statement may hold values: the message leaves it out.
    if statement.chars().count() > MAX_STATEMENT_LENGTH {
        return Err(invalid(format!(
            "1 validation error detected: Value at 'statement' failed to satisfy constraint: Member must have length \
             less than or equal to {MAX_STATEMENT_LENGTH}"
        )));
    }
    let (tokens, spans) = lex(statement)?;
    let text = statement.chars().collect();
    Parser { tokens, spans, text, position: 0, parameters, next_parameter: 0, depth: 0 }.statement()
}

/// What a statement does, for the client's retries of attempts that may have been applied (any
/// backend: statements are classified with this parser).
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Effect {
    /// A `SELECT`.
    Read,
    /// A write that may be sent again: `INSERT`, `DELETE` or an idempotent `UPDATE`.
    Resendable {
        /// `RETURNING ALL OLD *`.
        returns_old: bool,
        /// A `DELETE`.
        delete: bool,
    },
    /// An `UPDATE` that would apply twice, or a statement this parser does not know.
    Once,
}

/// The tables that statements name (those this parser parses), for faults injected for a table.
pub(crate) fn statement_tables<'a>(
    statements: impl IntoIterator<Item = (&'a String, &'a Vec<AttributeValue>)>,
) -> Vec<String> {
    let mut tables: Vec<String> = Vec::new();
    for (statement, parameters) in statements {
        if let Ok(parsed) = parse(statement, parameters)
            && !tables.iter().any(|table| table == parsed.table())
        {
            tables.push(parsed.table().to_owned());
        }
    }
    tables
}

/// The [`Effect`] of a statement.
pub(crate) fn effect(statement: &str, parameters: &[AttributeValue]) -> Effect {
    match parse(statement, parameters) {
        Ok(Statement::Select { .. }) => Effect::Read,
        Ok(Statement::Insert { .. }) => Effect::Resendable { returns_old: false, delete: false },
        Ok(Statement::Update { update, returning, .. }) if is_idempotent(&update) => {
            Effect::Resendable { returns_old: returning == Returning::AllOld, delete: false }
        }
        Ok(Statement::Update { .. }) => Effect::Once,
        Ok(Statement::Delete { returning, .. }) => {
            Effect::Resendable { returns_old: returning == Returning::AllOld, delete: true }
        }
        // Syntax this subset does not parse: reads are safe to send again, writes may not be.
        Err(_) => {
            let first = statement.split_whitespace().next().unwrap_or_default();
            if first.eq_ignore_ascii_case("SELECT") { Effect::Read } else { Effect::Once }
        }
    }
}

/// The values of top-level `attr = value` equalities joined by `AND`.
fn equalities(condition: &Condition, out: &mut Vec<(String, AttributeValue)>) {
    match condition {
        Condition::And(left, right) => {
            equalities(left, out);
            equalities(right, out);
        }
        Condition::Compare(Operand::Path(path), Comparator::Eq, Operand::Value(value))
        | Condition::Compare(Operand::Value(value), Comparator::Eq, Operand::Path(path))
            if path.is_top_level() =>
        {
            out.push((path.root().to_owned(), value.clone()));
        }
        _ => {}
    }
}

/// The partition key values a WHERE clause requires (DynamoDB's "non-optional hash key
/// conditions"): `key = value` and `key IN [...]`, joined by `AND`, or `OR`s of them. `None` when
/// an item with another partition key value could match.
fn partition_values(condition: &Condition, partition: &str) -> Option<Vec<AttributeValue>> {
    let names_partition = |path: &Path| path.is_top_level() && path.root() == partition;
    match condition {
        Condition::Compare(Operand::Path(path), Comparator::Eq, Operand::Value(value))
        | Condition::Compare(Operand::Value(value), Comparator::Eq, Operand::Path(path))
            if names_partition(path) =>
        {
            Some(vec![value.clone()])
        }
        Condition::In(Operand::Path(path), candidates) if names_partition(path) => candidates
            .iter()
            .map(|candidate| match candidate {
                Operand::Value(value) => Some(value.clone()),
                _ => None,
            })
            .collect(),
        Condition::And(left, right) => partition_values(left, partition).or_else(|| partition_values(right, partition)),
        Condition::Or(left, right) => {
            let mut values = partition_values(left, partition)?;
            values.extend(partition_values(right, partition)?);
            Some(values)
        }
        _ => None,
    }
}

/// Checks an `ORDER BY` clause like DynamoDB and returns the directions of the partition and
/// the sort key (`true`: descending).
fn order_directions(order: &[OrderKey], condition: Option<&Condition>, key: &KeyInfo) -> Result<(bool, bool)> {
    let condition =
        condition.ok_or_else(|| invalid("Must have WHERE clause in the statement when using ORDER BY clause."))?;
    let values = partition_values(condition, &key.partition.name).ok_or_else(|| {
        invalid("Must have at least one non-optional hash key condition in WHERE clause when using ORDER BY clause.")
    })?;
    let sort = key.sort.as_ref().map(|sort| sort.name.as_str());
    if let Some(other) =
        order.iter().find(|entry| entry.name != key.partition.name && Some(entry.name.as_str()) != sort)
    {
        return Err(invalid(format!(
            "Variable reference {} in ORDER BY clause must be part of the primary key",
            other.name
        )));
    }
    let direction =
        |name: Option<&str>| order.iter().find(|entry| Some(entry.name.as_str()) == name).map(|entry| entry.descending);
    let partition = direction(Some(&key.partition.name));
    if values.len() > 1 && partition.is_none() {
        return Err(invalid(
            "Must have hash key in ORDER BY clause when more than one hash key condition specified in WHERE clause.",
        ));
    }
    Ok((partition.unwrap_or(false), direction(sort).unwrap_or(false)))
}

/// The order of two values of a key attribute (by value, as DynamoDB orders keys).
fn key_order(left: &Item, right: &Item, name: &str) -> std::cmp::Ordering {
    match (left.get(name), right.get(name)) {
        (Some(left), Some(right)) => left.cmp_scalar(right).unwrap_or(std::cmp::Ordering::Equal),
        _ => std::cmp::Ordering::Equal,
    }
}

/// The full primary key named by a WHERE clause (required by UPDATE and DELETE).
fn full_key(table: &Table, condition: &Condition) -> Result<Item> {
    let mut found = Vec::new();
    equalities(condition, &mut found);
    let mut key = Item::new();
    for name in table.key.names() {
        let value = found
            .iter()
            .find(|(attribute, _)| attribute == name)
            .map(|(_, value)| value.clone())
            .ok_or_else(|| invalid("Where clause does not contain a mandatory equality on all key attributes"))?;
        key.insert(name.to_owned(), value);
    }
    Ok(key)
}

/// The item a statement reads or writes: its table name and key (for a write, the key
/// [`prepare_write`] writes). `None` when the table does not exist or the statement names no
/// full key.
fn addressed_item<'a>(state: &State, statement: &'a Statement) -> Option<(&'a str, StoredKey)> {
    let table = state.tables.get(statement.table())?;
    let key = match statement {
        Statement::Insert { item, .. } => table.key.item_key(item),
        Statement::Update { condition, .. }
        | Statement::Delete { condition, .. }
        | Statement::Select { condition: Some(condition), .. } => {
            full_key(table, condition).and_then(|key| table.key.exact_key(&key))
        }
        Statement::Select { condition: None, .. } => return None,
    };
    Some((statement.table(), key.ok()?))
}

/// The key an `UPDATE` or `DELETE` writes: like [`full_key`], refusing a key attribute given
/// two values ("Multiple conditions on same key pk. Only single item Update/Insert/Delete are
/// supported", captured against DynamoDB by dynoxide-rs); the same value twice is one key.
fn write_key(table: &Table, condition: &Condition) -> Result<Item> {
    let mut found = Vec::new();
    equalities(condition, &mut found);
    for name in table.key.names() {
        let mut values = found.iter().filter(|(attribute, _)| attribute == name).map(|(_, value)| value);
        if let Some(first) = values.next()
            && values.any(|value| value != first)
        {
            return Err(invalid(format!(
                "Multiple conditions on same key {name}. Only single item Update/Insert/Delete are supported"
            )));
        }
    }
    full_key(table, condition)
}

/// Prepares a write statement (shared by single statements, batches and transactions).
/// `on_failure` says what a failed condition returns (`ALL_OLD`: the stored item).
fn prepare_write(
    state: &State,
    statement: &Statement,
    on_failure: ReturnValuesOnConditionCheckFailure,
) -> Result<(Prepared, Returning), Failure> {
    let table = state.table(statement.table())?;
    let none = ReturnValuesOnConditionCheckFailure::None;
    match statement {
        Statement::Insert { item, .. } => {
            let key = table.validate_item(item)?;
            if table.items.contains_key(&key) {
                return Err(Failure::Invalid(
                    ServiceError::new("DuplicateItemException", "Duplicate primary key exists in table").into(),
                ));
            }
            Ok((prepare_put(table, item.clone(), None, none)?, Returning::None))
        }
        Statement::Update { update, condition, returning, .. } => {
            validate_update(update, &table.key.names())?;
            let key = write_key(table, condition)?;
            let stored = table.key.exact_key(&key)?;
            if !table.items.contains_key(&stored) {
                return Err(Failure::Condition(None));
            }
            Ok((prepare_update(table, &key, Some(update), Some(condition), on_failure)?, *returning))
        }
        Statement::Delete { condition, returning, .. } => {
            let key = write_key(table, condition)?;
            let stored = table.key.exact_key(&key)?;
            if !table.items.contains_key(&stored) {
                let prepared = Prepared {
                    table: table.name.clone(),
                    key: stored,
                    new: None,
                    writes: false,
                    read_size: 0,
                    updated_paths: Vec::new(),
                };
                return Ok((prepared, *returning));
            }
            Ok((prepare_delete(table, &key, Some(condition), on_failure)?, *returning))
        }
        Statement::Select { .. } => Err(Failure::Invalid(invalid("not a write statement"))),
    }
}

fn returned(prepared_old: Option<Item>, prepared_new: Option<Item>, returning: Returning) -> Vec<Item> {
    match returning {
        Returning::None => Vec::new(),
        Returning::AllOld => prepared_old.into_iter().collect(),
        Returning::AllNew => prepared_new.into_iter().collect(),
    }
}

/// The position of an item in the iteration order of a read: its key in the table, or its
/// entry in the index (the index key, then the table key).
type Position = (StoredKey, Option<StoredKey>);

/// The keys of each partition, first and last.
fn table_spans(partitions: Vec<StoredKey>) -> Vec<(StoredKey, StoredKey)> {
    partitions
        .into_iter()
        .map(|partition| {
            let end = partition.partition_end();
            (partition, end)
        })
        .collect()
}

/// The index entries of each partition, first and last.
fn index_spans(partitions: Vec<StoredKey>) -> Vec<((StoredKey, StoredKey), (StoredKey, StoredKey))> {
    partitions
        .into_iter()
        .map(|partition| {
            let end = (partition.partition_end(), StoredKey::max());
            ((partition, StoredKey::min()), end)
        })
        .collect()
}

/// The key ranges a `SELECT` reads, in key order: each span (inclusive bounds, in key order and
/// apart), or every key when there are none, and only the keys after `after`.
fn read_ranges<K: Ord + Clone>(spans: Option<Vec<(K, K)>>, after: Option<&K>) -> Vec<(Bound<K>, Bound<K>)> {
    let spans = match spans {
        Some(spans) => {
            spans.into_iter().map(|(lower, upper)| (Bound::Included(lower), Bound::Included(upper))).collect()
        }
        None => vec![(Bound::Unbounded, Bound::Unbounded)],
    };
    spans
        .into_iter()
        .filter_map(|(lower, upper)| {
            let Some(after) = after else { return Some((lower, upper)) };
            if matches!(&upper, Bound::Included(upper) if after >= upper) {
                return None;
            }
            let lower = match lower {
                Bound::Included(lower) if *after < lower => Bound::Included(lower),
                _ => Bound::Excluded(after.clone()),
            };
            Some((lower, upper))
        })
        .collect()
}

/// The position of the key a `NextToken` names (`None` when it is not a key of this read).
fn start_position(table: &Table, index: Option<&Index>, start: &Item) -> Option<Position> {
    let table_key = table.key.exact_key(&table.key.key_of(start)).ok()?;
    match index {
        None => Some((table_key, None)),
        Some(index) => Some((index.entry_key(start)?, Some(table_key))),
    }
}

/// The `NextToken` of a page: the key of the last item it evaluated (the page's
/// `LastEvaluatedKey`), as `name.typevalue` pairs in hexadecimal, joined by `:`.
fn next_token_of(key: &Item) -> String {
    let hex = |bytes: &[u8]| bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    let mut token = String::from("key");
    for (name, value) in key {
        let (kind, bytes) = match value {
            AttributeValue::S(text) => ('S', text.as_bytes()),
            AttributeValue::N(number) => ('N', number.as_str().as_bytes()),
            AttributeValue::B(bytes) => ('B', bytes.as_slice()),
            _ => continue, // key attributes are strings, numbers or binaries
        };
        token.push_str(&format!(":{}.{kind}{}", hex(name.as_bytes()), hex(bytes)));
    }
    token
}

/// The key a `NextToken` of [`next_token_of`] names (`None` when it is not such a token).
fn decode_next_token(token: &str) -> Option<Item> {
    fn bytes(hex: &str) -> Option<Vec<u8>> {
        if !hex.len().is_multiple_of(2) {
            return None;
        }
        (0..hex.len()).step_by(2).map(|index| u8::from_str_radix(hex.get(index..index + 2)?, 16).ok()).collect()
    }
    let mut parts = token.split(':');
    if parts.next() != Some("key") {
        return None;
    }
    let mut key = Item::new();
    for part in parts {
        let (name, value) = part.split_once('.')?;
        let name = String::from_utf8(bytes(name)?).ok()?;
        let value = match (value.get(..1)?, bytes(value.get(1..)?)?) {
            ("S", value) => AttributeValue::S(String::from_utf8(value).ok()?),
            ("N", value) => AttributeValue::N(Number::parse(&String::from_utf8(value).ok()?).ok()?),
            ("B", value) => AttributeValue::B(value),
            _ => return None,
        };
        key.insert(name, value);
    }
    Some(key)
}

/// Refuses a read of an index that names attributes the index does not hold, like DynamoDB
/// (captured by dynoxide-rs in eu-west-2, 2026-08-15): a projection of a global index (a local one
/// fetches them from the table), and a WHERE clause keyed on the index's partition key, of either
/// kind. An unkeyed WHERE clause is a scan, whose filter on them matches nothing.
fn check_index_attributes(
    index: &Index,
    table_key: &KeyInfo,
    projection: Option<&[Path]>,
    condition: Option<&Condition>,
) -> Result<()> {
    if index.global {
        let missing: Vec<&str> = projection
            .unwrap_or_default()
            .iter()
            .map(Path::root)
            .filter(|name| !index.holds(name, table_key))
            .collect();
        if !missing.is_empty() {
            return Err(invalid(format!(
                "One or more parameter values were invalid: Global secondary index {} does not project [{}]",
                index.name,
                missing.join(", ")
            )));
        }
    }
    let Some(condition) = condition.filter(|condition| keys_partition(condition, &index.key.partition.name)) else {
        return Ok(());
    };
    let mut missing: Vec<&str> = Vec::new();
    for name in condition_paths(condition).into_iter().map(Path::root) {
        if !index.holds(name, table_key) && !missing.contains(&name) {
            missing.push(name);
        }
    }
    if missing.is_empty() {
        return Ok(());
    }
    // "Secondary index", without Global or Local, on both kinds.
    Err(invalid(format!(
        "One or more parameter values were invalid: Secondary index {} does not project one or more filter attributes: [{}]",
        index.name,
        missing.join(", ")
    )))
}

/// Whether a WHERE clause is keyed on `partition` the way DynamoDB decides to query rather than
/// scan an index: it has no `OR` once `NOT` is pushed down to its conditions, and one of the
/// conditions it joins with `AND` is `partition = ...` or `partition IN [...]`.
fn keys_partition(condition: &Condition, partition: &str) -> bool {
    fn conjunction(condition: &Condition, negated: bool) -> bool {
        match condition {
            Condition::And(left, right) if !negated => conjunction(left, negated) && conjunction(right, negated),
            Condition::Or(left, right) if negated => conjunction(left, negated) && conjunction(right, negated),
            Condition::And(..) | Condition::Or(..) => false,
            Condition::Not(inner) => conjunction(inner, !negated),
            _ => true,
        }
    }
    fn names_partition(condition: &Condition, partition: &str) -> bool {
        let is_partition = |operand: &Operand| matches!(operand, Operand::Path(path) if path.is_top_level() && path.root() == partition);
        match condition {
            Condition::And(left, right) => names_partition(left, partition) || names_partition(right, partition),
            Condition::Compare(left, Comparator::Eq, right) => is_partition(left) || is_partition(right),
            Condition::In(value, _) => is_partition(value),
            _ => false,
        }
    }
    conjunction(condition, false) && names_partition(condition, partition)
}

fn select(
    state: &State,
    statement: &Statement,
    consistent: bool,
    limit: Option<u32>,
    next_token: Option<&str>,
    mode: crate::types::ReturnConsumedCapacity,
) -> Result<ExecuteStatementOutput> {
    let Statement::Select { table: table_name, index, projection, condition, order } = statement else {
        return Err(invalid("not a SELECT statement"));
    };
    let table = state.table(table_name)?;
    let index = match index {
        Some(name) => Some(table.index(name)?),
        None => None,
    };
    if consistent && index.is_some_and(|index| index.global) {
        return Err(invalid("Consistent reads are not supported on global secondary indexes"));
    }
    let key = index.map_or(&table.key, |index| &index.key);
    let directions = if order.is_empty() { None } else { Some(order_directions(order, condition.as_ref(), key)?) };
    if let Some(index) = index {
        check_index_attributes(index, &table.key, projection.as_deref(), condition.as_ref())?;
    }
    // A WHERE clause that names the partition key values is one query per value (no scan): only
    // their items are read, evaluated (`Limit`) and charged.
    let partitions: Option<Vec<StoredKey>> =
        condition.as_ref().and_then(|condition| partition_values(condition, &key.partition.name)).map(|values| {
            let mut partitions: Vec<StoredKey> = values.into_iter().map(|value| StoredKey::new(value, None)).collect();
            partitions.sort();
            partitions.dedup();
            partitions
        });
    // A page continues after the key of the last item the previous page evaluated, wherever that
    // key is now: deleted or inserted items do not shift the rows of later pages.
    let start = match next_token {
        Some(token) => {
            let start = decode_next_token(token).ok_or_else(|| invalid("Invalid NextToken"))?;
            let position = start_position(table, index, &start).ok_or_else(|| invalid("Invalid NextToken"))?;
            Some((position, start))
        }
        None => None,
    };
    // The rows in the order the read evaluates them. Without ORDER BY, the key order (partitions
    // by hash): each queried partition's range from the token's position on, read lazily, so a
    // page reads only the rows it evaluates.
    let rows: Box<dyn Iterator<Item = &Item> + '_> = match directions {
        None => match index {
            None => {
                let spans = partitions.map(table_spans);
                let after = start.map(|((position, _), _)| position);
                let ranges = read_ranges(spans, after.as_ref());
                Box::new(ranges.into_iter().flat_map(|range| table.items.range(range)).map(|(_, item)| item))
            }
            Some(index) => {
                let spans = partitions.map(index_spans);
                let after = start
                    .map(|((position, table_position), _)| (position, table_position.unwrap_or_else(StoredKey::min)));
                let ranges = read_ranges(spans, after.as_ref());
                Box::new(
                    ranges
                        .into_iter()
                        .flat_map(|range| index.entries.range(range))
                        .filter_map(|(_, table_key)| table.items.get(table_key)),
                )
            }
        },
        Some((partition_descending, sort_descending)) => {
            // ORDER BY sorts by the key values, ties in key order: every row of the queried
            // partitions is read and sorted, and the page starts after the token's row.
            let ordering = |left: (&Position, &Item), right: (&Position, &Item)| {
                let directed = |ordering: std::cmp::Ordering, descending: bool| {
                    if descending { ordering.reverse() } else { ordering }
                };
                directed(key_order(left.1, right.1, &key.partition.name), partition_descending)
                    .then_with(|| match &key.sort {
                        Some(sort) => directed(key_order(left.1, right.1, &sort.name), sort_descending),
                        None => std::cmp::Ordering::Equal,
                    })
                    .then_with(|| left.0.cmp(right.0))
            };
            let mut candidates: Vec<(Position, &Item)> = match index {
                None => {
                    let spans = partitions.map(table_spans);
                    read_ranges(spans, None)
                        .into_iter()
                        .flat_map(|range| table.items.range(range))
                        .map(|(stored, item)| ((stored.clone(), None), item))
                        .collect()
                }
                Some(index) => {
                    let spans = partitions.map(index_spans);
                    read_ranges(spans, None)
                        .into_iter()
                        .flat_map(|range| index.entries.range(range))
                        .filter_map(|(stored, table_key)| {
                            table.items.get(table_key).map(|item| ((stored.clone(), Some(table_key.clone())), item))
                        })
                        .collect()
                }
            };
            candidates.sort_by(|left, right| ordering((&left.0, left.1), (&right.0, right.1)));
            if let Some((position, start)) = &start {
                candidates.retain(|(candidate, item)| ordering((candidate, item), (position, start)).is_gt());
            }
            Box::new(candidates.into_iter().map(|(_, item)| item))
        }
    };
    // Like a query, a local index fetches each item from the table when the projection names an
    // attribute the index does not hold. The WHERE clause still reads the index entries.
    let fetch = index.zip(projection.as_ref()).is_some_and(|(index, paths)| index.fetches(paths, &table.key));
    let mut output = ExecuteStatementOutput::default();
    let mut read = PageRead::new(consistent);
    let mut last = None;
    let mut rows = rows.peekable();
    for (row, item) in rows.by_ref().enumerate() {
        let visible = match index {
            Some(index) => index.projected(item, &table.key),
            None => Cow::Borrowed(item),
        };
        last = Some(item);
        read.entry(&visible);
        if fetch {
            read.fetch(item);
        }
        if condition.as_ref().is_none_or(|condition| evaluate(condition, &visible)) {
            output.items.push(match projection {
                Some(paths) => project(if fetch { item } else { &visible }, paths),
                None => visible.into_owned(),
            });
        }
        if limit.is_some_and(|limit| row + 1 >= limit as usize) || read.is_full() {
            break;
        }
    }
    if let Some(last) = last
        && rows.peek().is_some()
    {
        let mut last_key = table.key.key_of(last);
        if let Some(index) = index {
            last_key.extend(index.key.key_of(last));
        }
        output.next_token = Some(next_token_of(&last_key));
        output.last_evaluated_key = Some(last_key);
    }
    let mut meter = CapacityMeter::default();
    read.charge(&mut meter, &table.name, index.map(|index| (index.name.as_str(), index.global)));
    output.consumed_capacity = meter.table_report(&table.name, mode);
    Ok(output)
}

/// `ExecuteStatement`.
pub fn execute_statement(state: &mut State, input: &ExecuteStatementInput) -> Result<ExecuteStatementOutput> {
    // Request members are checked before the statement is parsed.
    if input.limit == Some(0) {
        return Err(invalid(
            "1 validation error detected: Value '0' at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1",
        ));
    }
    let statement = parse(&input.statement, &input.parameters)?;
    if statement.is_read() {
        return select(
            state,
            &statement,
            input.consistent_read,
            input.limit,
            input.next_token.as_deref(),
            input.return_consumed_capacity,
        );
    }
    let on_failure = input.return_values_on_condition_check_failure;
    let (prepared, returning) = prepare_write(state, &statement, on_failure).map_err(Failure::into_error)?;
    let table_name = prepared.table.clone();
    let new = prepared.new.clone();
    let mut meter = CapacityMeter::default();
    let old = if prepared.writes {
        apply(state, prepared, &mut meter, 1.0)
    } else {
        // A DELETE of a missing item writes nothing, and is charged a write of the table.
        if let Some(table) = state.tables.get(&table_name) {
            meter.write(table, None, None, 1.0);
        }
        None
    };
    Ok(ExecuteStatementOutput {
        items: returned(old, new, returning),
        next_token: None,
        last_evaluated_key: None,
        consumed_capacity: meter.table_report(&table_name, input.return_consumed_capacity),
    })
}

/// The statements' tables that take no reads or writes: they do not exist or are still being
/// created. Asked once per call, so that every statement of a call gets the same answer, and the
/// call counts once towards the table's becoming active.
fn refused_tables<'a>(state: &State, statements: impl Iterator<Item = &'a Statement>) -> BTreeSet<String> {
    let names: BTreeSet<&str> = statements.map(Statement::table).collect();
    names.into_iter().filter(|name| state.active_table(name).is_none()).map(str::to_owned).collect()
}

fn statement_error(error: &Error) -> BatchStatementError {
    let (code, message) = match error {
        Error::Service(service) => {
            let code = match service.code.as_str() {
                "ConditionalCheckFailedException" => "ConditionalCheckFailed",
                "DuplicateItemException" => "DuplicateItem",
                "ResourceNotFoundException" => "ResourceNotFound",
                "ProvisionedThroughputExceededException" => "ProvisionedThroughputExceeded",
                "TransactionConflictException" => "TransactionConflict",
                _ => "ValidationError",
            };
            (code.to_owned(), service.message.clone())
        }
        other => ("ValidationError".to_owned(), other.to_string()),
    };
    BatchStatementError { code, message: Some(message), item: None }
}

/// The error of a statement whose condition failed, with the stored item when it asked for it.
fn condition_failed(item: Option<Item>) -> BatchStatementError {
    BatchStatementError {
        code: "ConditionalCheckFailed".into(),
        message: Some("The conditional request failed".into()),
        item,
    }
}

/// `BatchExecuteStatement`: up to 25 statements, each succeeding or failing on its own.
///
/// Like DynamoDB, the batch is refused as a whole when its statements mix reads and writes, or
/// name one item twice; statements that fail on their own take no part in either check.
/// Captured against DynamoDB by dynoxide-rs (`src/actions/batch_execute_statement.rs`).
pub fn batch_execute_statement(
    state: &mut State,
    input: &BatchExecuteStatementInput,
) -> Result<BatchExecuteStatementOutput> {
    if input.statements.is_empty() || input.statements.len() > 25 {
        return Err(invalid(
            "1 validation error detected: Value at 'statements' failed to satisfy constraint: Member must have length less than or equal to 25 and greater than or equal to 1",
        ));
    }
    let parsed: Vec<Result<Statement>> =
        input.statements.iter().map(|request| parse(&request.statement, &request.parameters)).collect();
    let statements = || parsed.iter().filter_map(|statement| statement.as_ref().ok());
    if statements().any(Statement::is_read) && statements().any(|statement| !statement.is_read()) {
        return Err(invalid("Read and write requests together in the same batch is not supported."));
    }
    let mut items = BTreeSet::new();
    for statement in statements() {
        if let Some(item) = addressed_item(state, statement)
            && !items.insert(item)
        {
            return Err(invalid("Provided list of item keys contains duplicates"));
        }
    }
    let refused = refused_tables(state, statements());
    let mut output = BatchExecuteStatementOutput::default();
    let mut meter = CapacityMeter::default();
    for (request, statement) in input.statements.iter().zip(parsed) {
        let response = match statement {
            Err(error) => BatchStatementResponse { error: Some(statement_error(&error)), table_name: None, item: None },
            Ok(statement) if refused.contains(statement.table()) => BatchStatementResponse {
                error: Some(statement_error(&table_not_found())),
                table_name: Some(statement.table().to_owned()),
                item: None,
            },
            Ok(statement) if statement.is_read() => {
                let table_name = statement.table().to_owned();
                match state.tables.get(&table_name) {
                    Some(table)
                        if !matches!(
                            &statement,
                            Statement::Select { condition: Some(condition), index: None, .. }
                                if full_key(table, condition).is_ok()
                        ) =>
                    {
                        BatchStatementResponse {
                            error: Some(BatchStatementError {
                                code: "ValidationError".into(),
                                message: Some("Select statements within BatchExecuteStatement must specify the primary key in the where clause.".into()),
                                item: None,
                            }),
                            table_name: None,
                            item: None,
                        }
                    }
                    _ => {
                        let mode = crate::types::ReturnConsumedCapacity::Total;
                        match select(state, &statement, request.consistent_read, None, None, mode) {
                            Ok(result) => {
                                // Each keyed read is charged on the table, summed per table.
                                if let Some(capacity) = &result.consumed_capacity {
                                    meter.read(&table_name, None, capacity.capacity_units);
                                }
                                BatchStatementResponse {
                                    error: None,
                                    table_name: Some(table_name),
                                    item: result.items.into_iter().next(),
                                }
                            }
                            Err(error) => BatchStatementResponse {
                                error: Some(statement_error(&error)),
                                table_name: Some(table_name),
                                item: None,
                            },
                        }
                    }
                }
            }
            Ok(statement) => {
                let table_name = statement.table().to_owned();
                match prepare_write(state, &statement, request.return_values_on_condition_check_failure) {
                    Ok((prepared, _)) => {
                        if prepared.writes {
                            apply(state, prepared, &mut meter, 1.0);
                        }
                        BatchStatementResponse { error: None, table_name: Some(table_name), item: None }
                    }
                    Err(Failure::Condition(item)) => BatchStatementResponse {
                        error: Some(condition_failed(item)),
                        table_name: Some(table_name),
                        item: None,
                    },
                    Err(Failure::Invalid(error)) => BatchStatementResponse {
                        error: Some(statement_error(&error)),
                        table_name: Some(table_name),
                        item: None,
                    },
                }
            }
        };
        output.responses.push(response);
    }
    output.consumed_capacity = meter.reports(input.return_consumed_capacity);
    Ok(output)
}

/// A hash of a transaction's statements (an idempotency token may only be reused for the same request).
pub fn fingerprint(input: &ExecuteTransactionInput) -> u64 {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    format!("{:?}", input.transact_statements).hash(&mut hasher);
    hasher.finish()
}

/// `ExecuteTransaction`: all reads or all writes; writes are applied all or nothing.
///
/// DynamoDB checks the request members, then each statement's parse and `RETURNING` clause,
/// then that the statements are all reads or all writes, then per statement its key; messages
/// captured against DynamoDB by dynoxide-rs (`src/actions/execute_transaction.rs`).
pub fn execute_transaction(state: &mut State, input: &ExecuteTransactionInput) -> Result<ExecuteTransactionOutput> {
    if input.transact_statements.is_empty() || input.transact_statements.len() > 100 {
        return Err(invalid(
            "1 validation error detected: Value at 'transactStatements' failed to satisfy constraint: Member must have length less than or equal to 100 and greater than or equal to 1",
        ));
    }
    if let Some(token) = &input.client_request_token
        && token.chars().count() > 36
    {
        return Err(invalid(format!(
            "1 validation error detected: Value '{token}' at 'clientRequestToken' failed to satisfy constraint: Member must have length less than or equal to 36"
        )));
    }
    let statements = input
        .transact_statements
        .iter()
        .map(|statement: &ParameterizedStatement| parse(&statement.statement, &statement.parameters))
        .collect::<Result<Vec<_>>>()?;
    for (index, statement) in statements.iter().enumerate() {
        let returning = match statement {
            Statement::Update { returning, .. } | Statement::Delete { returning, .. } => *returning,
            _ => Returning::None,
        };
        if returning != Returning::None {
            return Err(invalid(format!(
                "Validation failed in TransactStatements[{index}]: RETURNING clause is not supported in ExecuteTransaction."
            )));
        }
    }
    let reads = statements.iter().filter(|statement| statement.is_read()).count();
    if reads != 0 && reads != statements.len() {
        return Err(invalid(
            "ExecuteTransaction API does not support both read and write operations in the same request.",
        ));
    }
    // DynamoDB refuses a transaction that names an item twice, like TransactWriteItems and
    // TransactGetItems (every write is prepared against the items as they were, so the second
    // would undo the first). A statement without a table or a full key fails on its own below.
    let mut items = BTreeSet::new();
    for statement in &statements {
        if let Some(item) = addressed_item(state, statement)
            && !items.insert(item)
        {
            return Err(invalid("Transaction request cannot include multiple operations on one item"));
        }
    }
    let current = state.clock.now();
    let token = input.client_request_token.as_ref().map(|token| (token.clone(), fingerprint(input)));
    if let Some((token, fingerprint)) = &token
        && state.tokens.replayed(token, *fingerprint, current)?.is_some()
    {
        return Ok(ExecuteTransactionOutput::default());
    }
    let refused = refused_tables(state, statements.iter());
    let mut output = ExecuteTransactionOutput::default();
    let mut meter = CapacityMeter::default();
    if reads > 0 {
        // A read of a missing table cancels the transaction, like a write of one: reason
        // ResourceNotFound, None for the others (measured in eu-north-1 on 2026-10-31,
        // docs/parity).
        let mut reasons = Vec::new();
        for (index, statement) in statements.iter().enumerate() {
            let Statement::Select { condition: Some(condition), table, .. } = statement else {
                return Err(invalid(format!(
                    "Validation failed in TransactStatements[{index}]: Select statements within ExecuteTransaction must specify the primary key in the where clause."
                )));
            };
            match state.tables.get(table).filter(|_| !refused.contains(table)) {
                Some(table) => {
                    full_key(table, condition)?;
                    reasons.push(CancellationReason::none());
                }
                None => reasons.push(CancellationReason {
                    code: "ResourceNotFound".into(),
                    message: Some("Requested resource not found".into()),
                    item: None,
                }),
            }
        }
        if reasons.iter().any(|reason| reason.code != "None") {
            return Err(ServiceError::transaction_canceled(reasons).into());
        }
        for statement in &statements {
            let Statement::Select { table, .. } = statement else { continue };
            let table = state.table(table)?;
            let mode = crate::types::ReturnConsumedCapacity::None;
            let item = select(state, statement, true, None, None, mode)?.items.into_iter().next();
            // A transactional read: 2 units per 4 KB of the item, on the table.
            meter.read(&table.name, None, 2.0 * read_units(item.as_ref().map_or(0, item_size), true));
            output.responses.push(item);
        }
        output.consumed_capacity = meter.reports(input.return_consumed_capacity);
        return Ok(output);
    }
    let mut prepared = Vec::new();
    let mut reasons = Vec::new();
    let mut canceled = false;
    for (statement, request) in statements.iter().zip(&input.transact_statements) {
        let result = if refused.contains(statement.table()) {
            Err(Failure::Invalid(table_not_found()))
        } else {
            prepare_write(state, statement, request.return_values_on_condition_check_failure)
        };
        match result {
            Ok((write, _)) => {
                reasons.push(CancellationReason::none());
                prepared.push(write);
            }
            Err(Failure::Condition(item)) => {
                canceled = true;
                reasons.push(CancellationReason {
                    code: "ConditionalCheckFailed".into(),
                    message: Some("The conditional request failed".into()),
                    item,
                });
            }
            Err(Failure::Invalid(error)) => {
                canceled = true;
                let code = statement_error(&error).code;
                let message = match &error {
                    Error::Service(service) => service.message.clone(),
                    other => other.to_string(),
                };
                reasons.push(CancellationReason { code, message: Some(message), item: None });
            }
        }
    }
    if canceled {
        if let Some((token, fingerprint)) = token {
            state.tokens.record(token, fingerprint, current, None);
        }
        return Err(ServiceError::transaction_canceled(reasons).into());
    }
    for write in prepared {
        if write.writes {
            apply(state, write, &mut meter, 2.0);
        }
    }
    if let Some((token, fingerprint)) = token {
        state.tokens.record(token, fingerprint, current, Some(Vec::new()));
    }
    output.consumed_capacity = meter.reports(input.return_consumed_capacity);
    Ok(output)
}
