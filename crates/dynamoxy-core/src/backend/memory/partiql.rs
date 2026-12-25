//! A PartiQL subset for the in-memory backend: the statements applications use with DynamoDB.
//!
//! ```text
//! SELECT * | path, ... FROM "table"["index"] [WHERE condition] [ORDER BY key [ASC|DESC], ...]
//! INSERT INTO "table" VALUE {'attr': value, ...}
//! UPDATE "table" SET path = value [, ...] [REMOVE path] [SET ...] WHERE key = value [AND ...] [RETURNING (ALL|MODIFIED) (OLD|NEW) *]
//! DELETE FROM "table" WHERE key = value [AND ...] [RETURNING ALL OLD *]
//! ```
//!
//! Values: `?` parameters, `'strings'`, numbers, `TRUE`, `FALSE`, `NULL`, `[lists]`, `{'maps': ...}`,
//! `<<sets>>`. Conditions: `= <> != < <= > >=`, `[NOT] BETWEEN`, `[NOT] IN [...]`,
//! `IS [NOT] MISSING` (or a type: `NULL`, `STRING`, ...), `AND`, `OR`, `NOT`, `begins_with`,
//! `contains`, `attribute_type`, `size`.
//! `SET` values: `value`, `path + value`, `path - value`, `list_append(path, value)`,
//! `set_add(path, <<...>>)`, `set_delete(path, <<...>>)`.
//!
//! WHERE conditions become the same [`Condition`] AST as expressions, so evaluation matches.
//! What DynamoDB refuses of a statement it can read is in [`super::partiql_checks`].
//!
//! `ORDER BY` follows DynamoDB, which runs such a SELECT as one query per partition key value:
//! the WHERE clause must name the partition key values (`=` or `IN`, joined by `AND`, or `OR`s of
//! them), the keys are the partition and sort key of the table or index, and with more than one
//! partition key value the partition key must be one of them. Results are ordered by partition
//! key value, then by sort key, each in the direction of its first `ORDER BY` key (ascending by
//! default), and pages continue in that order. An `ORDER BY` without the sort key returns each
//! partition by sort key descending, whichever direction the partition key has (captured against
//! DynamoDB by dynoxide-rs in eu-west-2 and us-east-1 on 2026-10-09).
//!
//! A `SELECT` returns the value of each path under the last name in it: `a.b` as `b`, `a.l[0]` as
//! `l[0]`, not nested as a `ProjectionExpression` does.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use super::items::{Failure, Prepared, apply, prepare_delete, prepare_put, prepare_update};
use super::partiql_checks::{
    KeyRanges, check_key_not_empty, check_key_type, check_overlaps_of, check_projection, check_read_keys,
    check_statement, check_update_operands, check_update_paths, named_item, reads_by_key, selected_name,
};
use super::table::{
    CapacityMeter, HASH_KEY_TOO_LARGE, Index, KEY_MISMATCH, KeyAttribute, KeyInfo, PageRead, RANGE_KEY_TOO_LARGE,
    StoredKey, Table, read_units, write_units,
};
use super::transact::hash_value;
use super::{State, table_not_found};
use crate::error::{CancellationReason, Error, Result, ServiceError};
use crate::expr::{
    Comparator, Condition, Operand, Path, PathElement, SetValue, UpdateExpression, UpdateOperand, condition_paths,
    evaluate, is_idempotent, project, resolve,
};
use crate::types::{
    BatchExecuteStatementInput, BatchExecuteStatementOutput, BatchStatementError, BatchStatementResponse,
    ExecuteStatementInput, ExecuteStatementOutput, ExecuteTransactionInput, ExecuteTransactionOutput,
    ParameterizedStatement, ReturnValuesOnConditionCheckFailure,
};
use crate::value::{AttributeValue, Item, Number, item_size};

/// The words that a path's component after a dot cannot be without double quotes: `m.date` is
/// refused and `m."date"` is not. Captured against DynamoDB by dynoxide-rs (`src/partiql/parser.rs`),
/// each in eu-west-2 and us-east-1 on 2026-10-09.
const RESERVED: &str = "\
    absolute action add all allocate alter and any are as asc assertion at authorization avg bag begin between \
    bigint bit bit_length blob bool boolean by can_cast can_lossless_cast cascade cascaded case cast catalog char \
    char_length character character_length check clob close coalesce collate collation column commit conflict \
    connect connection constraint constraints continue convert corresponding count create cross current \
    current_date current_time current_timestamp current_user cursor date date_add date_diff deallocate dec decimal \
    declare default deferrable deferred delete desc describe descriptor diagnostics disconnect distinct do domain \
    double drop else end escape except exception exec execute exists external extract false fetch first float for \
    foreign found from full get global go goto grant group having identity immediate in index indicator initially \
    inner input insensitive insert int integer integer2 integer4 integer8 intersect interval into is isolation \
    join key language last left let level like limit list local lower match max min missing modified module names \
    national natural nchar new next no not nothing null nullif nulls numeric octet_length of offset old on only \
    open option or order outer output overlaps pad partial pivot position precision prepare preserve primary prior \
    privileges procedure public read real references relative remove restrict returning revoke right rollback rows \
    schema scroll section select session session_user set sexp size smallint some space sql sqlcode sqlerror \
    sqlstate string struct substring sum symbol system_user table temporary then time timestamp to transaction \
    translate trim true tuple union unique unknown unpivot update upper usage user using value values varchar \
    varying view when whenever where with work write zone";

/// The reserved words that are operators (`tests/partiql_is_and_grammar.rs` and
/// `tests/partiql_number_literals.rs` of dynoxide-rs).
const OPERATORS: &[&str] = &["and", "between", "in", "is", "like", "or"];

fn is_reserved(word: &str) -> bool {
    RESERVED.split(' ').any(|reserved| word.eq_ignore_ascii_case(reserved))
}

fn invalid(message: impl Into<String>) -> Error {
    Error::validation_exception(message)
}

fn not_well_formed(why: &str) -> Error {
    invalid(format!("Statement wasn't well formed, can't be processed: {why}"))
}

fn syntax(near: &str) -> Error {
    not_well_formed(&format!("unexpected token near '{near}'"))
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
        if let Some(symbol) = ["(", ")", "[", "]", "{", "}", ",", ".", ":", ";", "*", "=", "<", ">", "+", "-"]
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
pub(super) enum Returning {
    None,
    AllOld,
    AllNew,
    /// Only the paths the statement sets or removes, before it or after it.
    ModifiedOld,
    ModifiedNew,
}

impl Returning {
    fn returns_old(self) -> bool {
        matches!(self, Self::AllOld | Self::ModifiedOld)
    }
}

/// One key of an `ORDER BY` clause.
#[derive(Debug)]
pub(super) struct OrderKey {
    name: String,
    descending: bool,
}

#[derive(Debug)]
pub(super) enum Statement {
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

/// The types `IS` tests besides `MISSING`, and DynamoDB's names of them. Captured against DynamoDB
/// by dynoxide-rs (`tests/partiql_is_and_grammar.rs`).
const IS_TYPES: [(&str, &str); 9] = [
    ("NULL", "NULL"),
    ("BOOL", "BOOL"),
    ("BOOLEAN", "BOOL"),
    ("NUMERIC", "N"),
    ("STRING", "S"),
    ("BLOB", "B"),
    ("STRUCT", "M"),
    ("TUPLE", "M"),
    ("LIST", "L"),
];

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
    /// While the item of an `INSERT` is read (outside its lists), the keys that enclose the
    /// current position, without the attribute they are in; in a value of `SET`, the keys and
    /// list positions.
    item_path: Option<String>,
    /// Whether the literal being read is the item of an `INSERT`, at any depth.
    in_item: bool,
    /// Whether the literal being read is the list or map that `SET` gives an attribute.
    in_set: bool,
}

/// DynamoDB's refusal of a `<<set>>` whose first member is a parameter.
const PARAMETER_IN_BAG: &str = "Unsupported data type in Bag. DynamoDB only supports either numbers or strings in bags";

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

    /// The path an `UPDATE` changes, which no reserved word starts.
    fn target(&mut self) -> Result<Path> {
        if self.reserved().is_some() {
            return Err(not_well_formed("Expected identifier for simple path"));
        }
        self.path()
    }

    /// The word at the current position when DynamoDB reads it as a keyword, never as the name of
    /// an attribute (literals aside, and `MISSING`).
    fn reserved(&self) -> Option<&str> {
        match self.peek() {
            Some(Token::Word(word))
                if is_reserved(word)
                    && !["true", "false", "null", "missing"]
                        .iter()
                        .any(|literal| word.eq_ignore_ascii_case(literal)) =>
            {
                Some(word)
            }
            _ => None,
        }
    }

    fn path(&mut self) -> Result<Path> {
        self.check_name()?;
        let mut elements = vec![PathElement::Name(self.identifier()?)];
        loop {
            if self.at_symbol(".") {
                self.position += 1;
                if matches!(self.peek(), Some(Token::Word(word)) if is_reserved(word)) {
                    return Err(not_well_formed("Invalid path dot component"));
                }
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

    /// DynamoDB's refusal of a `?` within a value, where it takes literals only.
    fn misplaced_parameter(&self) -> Error {
        invalid(format!(
            "Unsupported data type: Parameter under key root{} at {}",
            self.item_path.as_deref().unwrap_or_default(),
            self.at(self.position)
        ))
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
                let item_path = parser.item_path.take();
                let mut values = Vec::new();
                parser.members("]", |parser| {
                    if let Some(path) = item_path.as_ref().filter(|_| parser.in_set) {
                        parser.item_path = Some(format!("{path}[{}]", values.len()));
                        if parser.peek() == Some(&Token::Param) {
                            return Err(parser.misplaced_parameter());
                        }
                    }
                    values.push(parser.literal()?);
                    Ok(())
                })?;
                parser.item_path = item_path;
                Ok(AttributeValue::L(values))
            }),
            Some(Token::Symbol("{")) => self.nested(|parser| {
                // The item itself, or a map in it (whose keys a refusal names) or in a `SET`.
                let within = parser.item_path.clone().filter(|_| parser.in_set || parser.depth > 1);
                let mut map = Item::new();
                parser.members("}", |parser| {
                    let key = match parser.peek().cloned() {
                        Some(Token::Str(key) | Token::Quoted(key)) => key,
                        _ => return Err(parser.error()),
                    };
                    // Captured against DynamoDB by dynoxide-rs in eu-west-2 and us-west-2 on 2026-11-30.
                    if parser.in_item && matches!(parser.peek(), Some(Token::Quoted(_))) {
                        let at = parser.at(parser.position);
                        return Err(invalid(format!(
                            "Tuple keys must be of type String. Actual type: Id under root at {at}"
                        )));
                    }
                    if key.is_empty() {
                        return Err(invalid("Path component cannot be an empty string"));
                    }
                    // Measured in eu-north-1 on 2026-12-25 (docs/parity, run 6, insert_key_twice).
                    if parser.in_item && map.contains_key(&key) {
                        let path = within.as_deref().unwrap_or_default();
                        let at = parser.at(parser.position);
                        return Err(invalid(format!("Duplicate keys in tuple. Key: {key} under root{path} at {at}")));
                    }
                    parser.position += 1;
                    parser.symbol(":")?;
                    if let Some(path) = &within {
                        parser.item_path = Some(format!("{path}.{key}"));
                        if parser.peek() == Some(&Token::Param) {
                            return Err(parser.misplaced_parameter());
                        }
                    }
                    map.insert(key, parser.literal()?);
                    if within.is_some() {
                        parser.item_path.clone_from(&within);
                    }
                    Ok(())
                })?;
                Ok(AttributeValue::M(map))
            }),
            Some(Token::Symbol("<<")) => self.nested(|parser| {
                let mut values = Vec::new();
                parser.members(">>", |parser| {
                    // Captured against DynamoDB by dynoxide-rs (tests/partiql_literal_refusals.rs).
                    if parser.peek() == Some(&Token::Param) {
                        return Err(if values.is_empty() {
                            invalid(format!("{PARAMETER_IN_BAG} at {}", parser.at(parser.position)))
                        } else {
                            parser.misplaced_parameter()
                        });
                    }
                    values.push(parser.literal()?);
                    Ok(())
                })?;
                set_value(values)
            }),
            _ => {
                self.position = self.position.saturating_sub(1);
                Err(self.error())
            }
        }
    }

    /// The members of a list, which one comma separates, up to and with the symbol that closes it.
    fn members(&mut self, close: &'static str, mut member: impl FnMut(&mut Self) -> Result<()>) -> Result<()> {
        if !self.at_symbol(close) {
            member(self)?;
            while self.at_symbol(",") {
                self.position += 1;
                member(self)?;
            }
        }
        self.symbol(close)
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

    /// Refuses a reserved word where the name of an attribute has to be, which double quotes make it
    /// (measured in eu-north-1 on 2026-12-25 with `size`, `value`, `group`, `date` and `count`, in a
    /// `SELECT` list and in a condition, `docs/parity`, run 6; the operators, `time` and `cast` as
    /// dynoxide-rs captured them where a term starts).
    fn check_name(&self) -> Result<()> {
        let Some(word) = self.reserved() else { return Ok(()) };
        Err(not_well_formed(match word.to_ascii_lowercase().as_str() {
            word if OPERATORS.contains(&word) => "Unexpected operator",
            "date" => "Expected date string followed by the keyword DATE, found SYMBOL",
            "time" => "Expected time string followed by the keyword TIME OR TIME WITH TIME ZONE, found SYMBOL",
            "cast" => "Missing left parenthesis after cast",
            _ => "Unexpected keyword",
        }))
    }

    /// Refuses a word that starts no term.
    fn check_term(&self) -> Result<()> {
        if self.at_keyword("MISSING") {
            return Err(invalid("MISSING must be compared using IS operator"));
        }
        self.check_name()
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
        self.check_term()?;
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
                let argument = self.operand()?;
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
                return Ok(if negated {
                    Condition::AttributeExists(path)
                } else {
                    Condition::AttributeNotExists(path)
                });
            } else if let Some((_, kind)) = IS_TYPES.iter().find(|(word, _)| self.at_keyword(word)) {
                Condition::AttributeType(path, Operand::Value(AttributeValue::s(*kind)))
            } else {
                return Err(not_well_formed("Expected type name"));
            };
            self.position += 1;
            return Ok(if negated { Condition::Not(Box::new(condition)) } else { condition });
        }
        // `x NOT IN [...]` is `NOT x IN [...]`, and so is `x NOT BETWEEN ...`.
        let negated = self.at_keyword("NOT");
        self.position += usize::from(negated);
        let negate = |condition: Condition| if negated { Condition::Not(Box::new(condition)) } else { condition };
        if self.at_keyword("BETWEEN") {
            self.position += 1;
            let low = self.operand()?;
            self.keyword("AND")?;
            let high = self.operand()?;
            return Ok(negate(Condition::Between(left, low, high)));
        }
        if self.at_keyword("IN") {
            self.position += 1;
            let close = if self.at_symbol("[") {
                self.position += 1;
                "]"
            } else {
                self.symbol("(")?;
                ")"
            };
            let mut candidates = Vec::new();
            self.members(close, |parser| {
                candidates.push(parser.operand()?);
                Ok(())
            })?;
            // Measured in eu-north-1 on 2026-12-25 (docs/parity, run 6, in_none).
            if candidates.is_empty() {
                return Err(invalid(
                    "IN operator must have a left hand argument of type Variable Reference and right hand argument of type Seq with at least one member",
                ));
            }
            // Captured against DynamoDB by dynoxide-rs in eu-west-2 on 2026-10-10.
            if candidates.len() > 100 {
                return Err(invalid(format!(
                    "The IN operator is provided with too many operands; number of operands: {}",
                    candidates.len()
                )));
            }
            return Ok(negate(Condition::In(left, candidates)));
        }
        if negated {
            return Err(self.error());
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
        let function = match self.peek() {
            Some(Token::Word(name)) if self.tokens.get(self.position + 1) == Some(&Token::Symbol("(")) => {
                name.to_ascii_lowercase()
            }
            _ => return Ok(UpdateOperand::Path(self.path()?)),
        };
        if !["list_append", "if_not_exists"].contains(&function.as_str()) {
            return Ok(UpdateOperand::Path(self.path()?));
        }
        self.nested(|parser| {
            parser.position += 2;
            let first = parser.update_operand()?;
            parser.symbol(",")?;
            let second = Box::new(parser.update_operand()?);
            parser.symbol(")")?;
            match first {
                first if function == "list_append" => Ok(UpdateOperand::ListAppend(Box::new(first), second)),
                UpdateOperand::Path(existing) => Ok(UpdateOperand::IfNotExists(existing, second)),
                _ => Err(parser.error()),
            }
        })
    }

    fn returning(&mut self) -> Result<Returning> {
        if !self.at_keyword("RETURNING") {
            return Ok(Returning::None);
        }
        self.position += 1;
        let modified = self.at_keyword("MODIFIED");
        self.keyword(if modified { "MODIFIED" } else { "ALL" })?;
        let returning = match (self.at_keyword("OLD"), self.at_keyword("NEW")) {
            (true, _) if modified => Returning::ModifiedOld,
            (true, _) => Returning::AllOld,
            (_, true) if modified => Returning::ModifiedNew,
            (_, true) => Returning::AllNew,
            _ => return Err(self.error()),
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
                // `SELECT VALUE x FROM ...` returns bare values, and `SELECT value FROM ...` is read as
                // one without its x (docs/parity, run 6, reserved_value_selected).
                if self.at_keyword("VALUE") {
                    return Err(not_well_formed("Expected data manipulation"));
                }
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
            if self.peek() == Some(&Token::Param) {
                // Measured in eu-north-1 on 2026-12-25 (docs/parity, run 6, insert_value_parameter).
                return Err(invalid(format!(
                    "Unsupported format in item expression. Please use struct format {{...}} to express item values for insert statement. at {}",
                    self.at(self.position)
                )));
            }
            self.item_path = Some(String::new());
            self.in_item = true;
            let value = self.literal()?;
            self.item_path = None;
            self.in_item = false;
            let AttributeValue::M(item) = value else {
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
            // Any number of clauses: `SET` takes a list of assignments, `REMOVE` one path (captured
            // against DynamoDB by dynoxide-rs in eu-west-2 on 2026-10-09 and 2026-10-18).
            loop {
                if self.at_keyword("SET") {
                    self.position += 1;
                    self.assignment(&mut update)?;
                    while self.at_symbol(",") {
                        self.position += 1;
                        self.assignment(&mut update)?;
                    }
                } else if self.at_keyword("REMOVE") {
                    self.position += 1;
                    update.remove.push(self.target()?);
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
            Statement::Delete { table, condition, returning }
        } else {
            return Err(self.error());
        };
        // One semicolon may end a statement.
        if self.at_symbol(";") {
            self.position += 1;
        }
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
        self.members(")", |parser| {
            arguments.push((parser.position, parser.update_operand()?));
            Ok(())
        })?;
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

    /// `path = value` of a `SET` clause.
    fn assignment(&mut self, update: &mut UpdateExpression) -> Result<()> {
        let path = self.target()?;
        self.symbol("=")?;
        self.set_value(path, update)
    }

    fn set_value(&mut self, path: Path, update: &mut UpdateExpression) -> Result<()> {
        if let Some(Token::Word(name)) = self.peek().cloned()
            && self.tokens.get(self.position + 1) == Some(&Token::Symbol("("))
        {
            let lower = name.to_ascii_lowercase();
            if lower == "set_add" || lower == "set_delete" {
                return self.set_function(path, &lower, update);
            }
        }
        // DynamoDB takes no parameter in the list or map a `SET` gives an attribute (measured in
        // eu-north-1 on 2026-12-25, docs/parity, run 6, set_list_of_parameters, set_map_of_parameters).
        // In a list that is the argument of a function it was not asked, and is taken here.
        self.in_set = self.at_symbol("[") || self.at_symbol("{");
        self.item_path = self.in_set.then(String::new);
        let left = self.update_operand()?;
        self.in_set = false;
        self.item_path = None;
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
    for value in values {
        match value {
            AttributeValue::S(text) => strings.push(text),
            AttributeValue::N(number) => numbers.push(number),
            // No literal is binary, and a parameter is refused before (`PARAMETER_IN_BAG`).
            _ => return Err(invalid("Unsupported type: sets may only contain strings, numbers or binaries")),
        }
    }
    match (strings.is_empty(), numbers.is_empty()) {
        (false, true) => Ok(AttributeValue::Ss(strings)),
        (true, false) => Ok(AttributeValue::Ns(numbers)),
        _ => Err(invalid("A set must be non-empty and contain values of a single type")),
    }
}

/// DynamoDB's limit on the length of a statement. It also bounds the conditions that `AND` and
/// `OR` chain into nested trees without nesting (dropping and evaluating them recurses).
const MAX_STATEMENT_LENGTH: usize = 8192;

/// Refuses a statement that is too long, which `member` of the request holds.
fn check_length(statement: &str, member: &str) -> Result<()> {
    // The statement may hold values: the message leaves it out.
    if statement.chars().count() > MAX_STATEMENT_LENGTH {
        return Err(invalid(format!(
            "1 validation error detected: Value at '{member}' failed to satisfy constraint: Member must have length \
             less than or equal to {MAX_STATEMENT_LENGTH}"
        )));
    }
    Ok(())
}

/// Parses a statement to run it, refusing what DynamoDB refuses before it looks up the table.
fn checked(statement: &str, parameters: &[AttributeValue]) -> Result<Statement> {
    let statement = parse(statement, parameters)?;
    check_statement(&statement)?;
    Ok(statement)
}

fn parse(statement: &str, parameters: &[AttributeValue]) -> Result<Statement> {
    check_length(statement, "statement")?;
    let (tokens, spans) = lex(statement)?;
    let text = statement.chars().collect();
    Parser {
        tokens,
        spans,
        text,
        position: 0,
        parameters,
        next_parameter: 0,
        depth: 0,
        item_path: None,
        in_item: false,
        in_set: false,
    }
    .statement()
}

/// What a statement does, for the client's retries of attempts that may have been applied (any
/// backend: statements are classified with this parser).
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Effect {
    /// A `SELECT`.
    Read,
    /// A write that may be sent again: `INSERT`, `DELETE` or an idempotent `UPDATE`.
    Resendable {
        /// `RETURNING ALL OLD *` or `MODIFIED OLD *`.
        returns_old: bool,
        /// A `DELETE`.
        delete: bool,
        /// `MODIFIED OLD *` of an `UPDATE` that only removes: once it was applied, there may be no
        /// old value left to return.
        removes: bool,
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
        Ok(Statement::Insert { .. }) => Effect::Resendable { returns_old: false, delete: false, removes: false },
        Ok(Statement::Update { update, returning, .. }) if is_idempotent(&update) => {
            // As for `UPDATED_OLD` (`updated_old` in client.rs).
            let removes = returning == Returning::ModifiedOld && update.set.is_empty() && update.add.is_empty();
            Effect::Resendable { returns_old: returning.returns_old(), delete: false, removes }
        }
        Ok(Statement::Update { .. }) => Effect::Once,
        Ok(Statement::Delete { returning, .. }) => {
            Effect::Resendable { returns_old: returning.returns_old(), delete: true, removes: false }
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
pub(super) fn partition_values(condition: &Condition, partition: &str) -> Option<Vec<AttributeValue>> {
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

/// Checks what an `ORDER BY` clause names like DynamoDB.
fn check_order(order: &[OrderKey], condition: Option<&Condition>, key: &KeyInfo) -> Result<()> {
    if condition.is_none() {
        return Err(invalid("Must have WHERE clause in the statement when using ORDER BY clause."));
    }
    if let Some(other) = order.iter().find(|entry| !key.has(&entry.name)) {
        return Err(invalid(format!("Attribute {} in ORDER BY clause must be part of the primary key", other.name)));
    }
    Ok(())
}

/// The directions of the partition and the sort key of a checked `ORDER BY` clause (`true`:
/// descending), and what the clause needs of the WHERE clause.
fn order_directions(order: &[OrderKey], condition: Option<&Condition>, key: &KeyInfo) -> Result<(bool, bool)> {
    let values = condition
        .filter(|condition| reads_by_key(key, condition))
        .and_then(|condition| partition_values(condition, &key.partition.name))
        .ok_or_else(|| {
            invalid(
                "Must have at least one non-optional hash key condition in WHERE clause when using ORDER BY clause.",
            )
        })?;
    let direction =
        |name: Option<&str>| order.iter().find(|entry| Some(entry.name.as_str()) == name).map(|entry| entry.descending);
    let partition = direction(Some(&key.partition.name));
    if values.len() > 1 && partition.is_none() {
        return Err(invalid(
            "Must have hash key in ORDER BY clause when more than one hash key condition specified in WHERE clause.",
        ));
    }
    Ok((partition.unwrap_or(false), direction(key.sort.as_ref().map(|sort| sort.name.as_str())).unwrap_or(true)))
}

/// The order of two values of a key attribute (by value, as DynamoDB orders keys).
fn key_order(left: &Item, right: &Item, name: &str) -> std::cmp::Ordering {
    match (left.get(name), right.get(name)) {
        (Some(left), Some(right)) => left.cmp_scalar(right).unwrap_or(std::cmp::Ordering::Equal),
        _ => std::cmp::Ordering::Equal,
    }
}

/// The item a statement reads or writes: its table name and key (for a write, the key
/// [`prepare_write`] writes). `None` when the table does not exist or the statement names no
/// full key.
fn addressed_item<'a>(state: &State, statement: &'a Statement) -> Option<(&'a str, StoredKey)> {
    let table = state.tables.get(statement.table())?;
    let key = match statement {
        Statement::Insert { item, .. } => table.key.item_key(item),
        Statement::Update { condition, .. } | Statement::Delete { condition, .. } => {
            write_key(table, condition, true).and_then(|key| table.key.exact_key(&key))
        }
        Statement::Select { condition: Some(condition), index: None, .. } => {
            table.key.exact_key(&named_item(&table.key, condition)?)
        }
        Statement::Select { .. } => return None,
    };
    Some((statement.table(), key.ok()?))
}

/// The value an `UPDATE` or `DELETE` gives each key attribute it names, in its top-level
/// equalities, and the refusal of a key attribute given two values ("Multiple conditions on same
/// key pk. Only single item Update/Insert/Delete are supported", captured against DynamoDB by
/// dynoxide-rs); the same value twice is one key.
fn named_keys(key: &KeyInfo, condition: &Condition) -> impl Iterator<Item = Result<(KeyAttribute, AttributeValue)>> {
    let mut found = Vec::new();
    equalities(condition, &mut found);
    key.attributes().cloned().collect::<Vec<_>>().into_iter().filter_map(move |attribute| {
        let mut values = found.iter().filter(|(name, _)| *name == attribute.name).map(|(_, value)| value);
        let first = values.next()?.clone();
        if values.any(|value| *value != first) {
            return Some(Err(invalid(format!(
                "Multiple conditions on same key {}. Only single item Update/Insert/Delete are supported",
                attribute.name
            ))));
        }
        Some(Ok((attribute, first)))
    })
}

/// The key an `UPDATE` or `DELETE` writes, which its WHERE clause has to name in full.
/// An empty value of a key attribute has PartiQL's own message, except in a transaction
/// (`in_transaction`), which refuses it like any action (`docs/parity`, run 6, empty_key_*).
fn write_key(table: &Table, condition: &Condition, in_transaction: bool) -> Result<Item> {
    let mut key = Item::new();
    for named in named_keys(&table.key, condition) {
        let (attribute, value) = named?;
        check_key_type(&attribute, &value)?;
        if !in_transaction {
            check_key_not_empty(&value)?;
        }
        key.insert(attribute.name, value);
    }
    if key.len() < table.key.names().len() {
        return Err(invalid("Where clause does not contain a mandatory equality on all key attributes"));
    }
    Ok(key)
}

/// Whether a WHERE clause asks more than which key its item has.
fn asks_more_than_the_key(key: &KeyInfo, condition: &Condition) -> bool {
    match condition {
        Condition::And(left, right) => asks_more_than_the_key(key, left) || asks_more_than_the_key(key, right),
        Condition::Compare(Operand::Path(path), Comparator::Eq, Operand::Value(_))
        | Condition::Compare(Operand::Value(_), Comparator::Eq, Operand::Path(path)) => {
            !path.is_top_level() || !key.has(path.root())
        }
        _ => true,
    }
}

/// Prepares a write statement (shared by single statements, batches and transactions).
/// `on_failure` says what a failed condition returns (`ALL_OLD`: the stored item).
///
/// A key of the wrong type has PartiQL's own message in an `INSERT`, too, except in a transaction,
/// which checks it like `PutItem` (`in_transaction`).
fn prepare_write(
    state: &State,
    statement: &Statement,
    on_failure: ReturnValuesOnConditionCheckFailure,
    in_transaction: bool,
) -> Result<(Prepared, Returning), Failure> {
    let table = state.table(statement.table())?;
    let none = ReturnValuesOnConditionCheckFailure::None;
    match statement {
        Statement::Insert { item, .. } => {
            if !in_transaction {
                for attribute in table.key.attributes() {
                    item.get(&attribute.name).map_or(Ok(()), |value| check_key_type(attribute, value))?;
                }
            }
            let key = table.validate_item(item)?;
            if table.items.contains_key(&key) {
                return Err(Failure::Invalid(
                    ServiceError::new("DuplicateItemException", "Duplicate primary key exists in table").into(),
                ));
            }
            Ok((prepare_put(table, item.clone(), None, none)?, Returning::None))
        }
        Statement::Update { update, condition, returning, .. } => {
            let key = write_key(table, condition, in_transaction)?;
            check_update_paths(update, &table.key)?;
            let stored = table.key.exact_key(&key)?;
            let Some(old) = table.items.get(&stored) else {
                return Err(Failure::Condition(None));
            };
            if evaluate(condition, old) {
                check_update_operands(update)?;
            }
            Ok((prepare_update(table, &key, Some(update), Some(condition), on_failure)?, *returning))
        }
        Statement::Delete { condition, returning, .. } => {
            let key = write_key(table, condition, in_transaction)?;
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

/// What a write returns, `paths` being those it changed. A `MODIFIED` clause that leaves nothing
/// returns no row (captured against DynamoDB by dynoxide-rs, `tests/partiql.rs`).
fn returned(old: Option<Item>, new: Option<Item>, returning: Returning, paths: &[Path]) -> Vec<Item> {
    let modified = |item: Option<Item>| {
        item.map(|item| project(&item, paths)).into_iter().filter(|item| !item.is_empty()).collect()
    };
    match returning {
        Returning::None => Vec::new(),
        Returning::AllOld => old.into_iter().collect(),
        Returning::AllNew => new.into_iter().collect(),
        Returning::ModifiedOld => modified(old),
        Returning::ModifiedNew => modified(new),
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

/// The key ranges a `SELECT` reads, in the order it reads them: each span (inclusive bounds,
/// apart), or every key when there are none, and only the keys after `after`, which is in one.
fn read_ranges<K: Ord + Clone>(spans: Option<Vec<(K, K)>>, after: Option<&K>) -> Vec<(Bound<K>, Bound<K>)> {
    let Some(spans) = spans else {
        return vec![(after.map_or(Bound::Unbounded, |after| Bound::Excluded(after.clone())), Bound::Unbounded)];
    };
    let whole = |(lower, upper)| (Bound::Included(lower), Bound::Included(upper));
    let Some(after) = after else { return spans.into_iter().map(whole).collect() };
    let mut spans = spans.into_iter().skip_while(|(lower, upper)| after < lower || after > upper);
    let continued = spans.next().filter(|(_, upper)| after < upper);
    continued
        .map(|(_, upper)| (Bound::Excluded(after.clone()), Bound::Included(upper)))
        .into_iter()
        .chain(spans.map(whole))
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

/// What a `NextToken` belongs to: the statement as it is written, and its parameters. DynamoDB
/// refuses it with any other request (measured in eu-north-1 on 2026-12-25, `docs/parity`, run 6,
/// `token_other_statement`), but for another `Limit`. That a space more is another statement, and
/// the members of a set in another order the same parameter, dynoxide-rs captured on 2026-10-10.
fn token_binding(statement: &str, parameters: &[AttributeValue]) -> u64 {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    statement.hash(&mut hasher);
    for parameter in parameters {
        let mut parameter = parameter.clone();
        match &mut parameter {
            AttributeValue::Ss(members) => members.sort_unstable(),
            AttributeValue::Ns(members) => members.sort_unstable(),
            AttributeValue::Bs(members) => members.sort_unstable(),
            _ => {}
        }
        hash_value(&parameter, &mut hasher);
    }
    hasher.finish()
}

/// The `NextToken` of a page: what it belongs to ([`token_binding`]) and the key of the last item
/// the page evaluated (its `LastEvaluatedKey`), as `name.typevalue` pairs in hexadecimal, joined by `:`.
fn next_token_of(binding: u64, key: &Item) -> String {
    let hex = |bytes: &[u8]| bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    let mut token = format!("key{binding:016x}");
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

/// What a `NextToken` of [`next_token_of`] belongs to, and the key it names (`None` when it is not
/// such a token).
fn decode_next_token(token: &str) -> Option<(u64, Item)> {
    fn bytes(hex: &str) -> Option<Vec<u8>> {
        if !hex.len().is_multiple_of(2) {
            return None;
        }
        (0..hex.len()).step_by(2).map(|index| u8::from_str_radix(hex.get(index..index + 2)?, 16).ok()).collect()
    }
    let mut parts = token.split(':');
    let binding = u64::from_str_radix(parts.next()?.strip_prefix("key")?, 16).ok()?;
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
    Some((binding, key))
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
/// scan an index: one of the conditions it joins with `AND` is `partition = ...` or
/// `partition IN [...]`, also beside an `OR` of others (captured by dynoxide-rs in eu-west-2 and
/// us-east-1, 2026-10-23).
fn keys_partition(condition: &Condition, partition: &str) -> bool {
    let is_partition =
        |operand: &Operand| matches!(operand, Operand::Path(path) if path.is_top_level() && path.root() == partition);
    match condition {
        Condition::And(left, right) => keys_partition(left, partition) || keys_partition(right, partition),
        Condition::Compare(left, Comparator::Eq, right) => is_partition(left) || is_partition(right),
        Condition::In(value, _) => is_partition(value),
        _ => false,
    }
}

/// What a `SELECT` of `paths` returns of an item: the value of each path under its own name.
fn selected(item: &Item, paths: &[Path]) -> Item {
    paths.iter().filter_map(|path| Some((selected_name(path), resolve(item, path)?.clone()))).collect()
}

fn select(
    state: &State,
    statement: &Statement,
    consistent: bool,
    limit: Option<u32>,
    next_token: Option<&str>,
    binding: u64,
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
        return Err(invalid("Strongly consistent read is not supported on Global Secondary Indexes"));
    }
    let key = index.map_or(&table.key, |index| &index.key);
    // The keys an ORDER BY names are checked before the WHERE clause, and what it needs of the
    // WHERE clause after it (captured against DynamoDB by dynoxide-rs).
    if !order.is_empty() {
        check_order(order, condition.as_ref(), key)?;
    }
    if let Some(condition) = condition {
        check_read_keys(key, condition)?;
    }
    let directions = if order.is_empty() { None } else { Some(order_directions(order, condition.as_ref(), key)?) };
    if let Some(paths) = projection {
        check_projection(paths)?;
    }
    if let Some(index) = index {
        check_index_attributes(index, &table.key, projection.as_deref(), condition.as_ref())?;
    }
    // A WHERE clause that names the partition key values is one read per value, or per key it gives
    // (no scan): only their items are read, evaluated (`Limit`) and charged.
    let ranges = KeyRanges::new(key, condition.as_ref(), directions.unwrap_or_default());
    let partitions = ranges.partitions();
    if partitions.as_ref().is_some_and(|partitions| partitions.len() > MAX_PARTITIONS) {
        return Err(invalid("Too many decomposed read operations for a given query."));
    }
    // A page continues after the key of the last item the previous page evaluated, wherever that
    // key is now: deleted or inserted items do not shift the rows of later pages.
    let start = match next_token {
        Some(token) => {
            let (belongs_to, start) = decode_next_token(token).ok_or_else(|| invalid("Invalid NextToken"))?;
            if belongs_to != binding {
                return Err(invalid("NextToken does not match request"));
            }
            let position = start_position(table, index, &start).ok_or_else(|| invalid("Invalid NextToken"))?;
            Some((position, start))
        }
        None => None,
    };
    // The rows in the order the read evaluates them. Without ORDER BY, a scan's are in key order
    // (partitions by hash) and those of the queried partitions by partition key value, each from
    // the token's position on, read lazily, so a page reads only the rows it evaluates.
    let rows: Box<dyn Iterator<Item = &Item> + '_> = match directions {
        None => match index {
            None => {
                let spans = partitions.map(table_spans);
                let after = start.as_ref().map(|((position, _), _)| position.clone());
                let ranges = read_ranges(spans, after.as_ref());
                Box::new(ranges.into_iter().flat_map(|range| table.items.range(range)).map(|(_, item)| item))
            }
            Some(index) => {
                let spans = partitions.map(index_spans);
                let after = start.as_ref().map(|((position, table_position), _)| {
                    (position.clone(), table_position.clone().unwrap_or_else(StoredKey::min))
                });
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
    // Of the partitions, a sort key condition reads the keys it gives alone. A page that `Limit`
    // ends has a `NextToken` even when no key is left, except after a plain read of a key range
    // in ascending order (captured against DynamoDB by dynoxide-rs in eu-west-2 and us-east-1 on
    // 2026-11-06 and 2026-11-13), when it is the first page (measured in eu-north-1 on 2026-12-25,
    // docs/parity, run 6, token_other_limit).
    let ends_with_last_key =
        ranges.ends_with_last_key() && start.is_none() && directions.is_none_or(|(_, descending)| !descending);
    let mut limit_reached = false;
    // The size of what each read of the statement took: DynamoDB rounds each up by itself.
    let mut charged = Charged::new(table, index, &ranges, start.as_ref().map(|(_, start)| start));
    let mut rows = rows.filter(|item| ranges.take(item)).peekable();
    for (row, item) in rows.by_ref().enumerate() {
        let visible = match index {
            Some(index) => index.projected(item, &table.key),
            None => Cow::Borrowed(item),
        };
        last = Some(item);
        read.entry(&visible);
        charged.row(item, item_size(&visible));
        if fetch {
            read.fetch(item);
        }
        if condition.as_ref().is_none_or(|condition| evaluate(condition, &visible)) {
            output.items.push(match projection {
                Some(paths) => selected(if fetch { item } else { &visible }, paths),
                None => visible.into_owned(),
            });
        }
        limit_reached = limit.is_some_and(|limit| row + 1 >= limit as usize);
        if limit_reached || read.is_full() {
            break;
        }
    }
    if let Some(last) = last
        && (rows.peek().is_some() || (limit_reached && !ends_with_last_key))
    {
        let mut last_key = table.key.key_of(last);
        if let Some(index) = index {
            last_key.extend(index.key.key_of(last));
        }
        output.next_token = Some(next_token_of(binding, &last_key));
        output.last_evaluated_key = Some(last_key);
    }
    let mut meter = CapacityMeter::default();
    let index = index.map(|index| (index.name.as_str(), index.global));
    read.charge(&mut meter, &table.name, index, &charged.parts(output.next_token.is_some()));
    output.consumed_capacity = meter.table_report(&table.name, mode);
    Ok(output)
}

/// The most partition key values a `SELECT` takes. DynamoDB documents it of `IN`, and refused 51 of
/// them for its "decomposed read operations" (measured in eu-north-1 on 2026-12-25, `docs/parity`,
/// run 6, `in_51_partitions`). Whether each value of the sort key counts too was not asked.
const MAX_PARTITIONS: usize = 50;

/// What a page of a `SELECT` read, by the reads DynamoDB makes of it: each is rounded up by itself,
/// and one that finds nothing costs as much as one of 4 KB.
///
/// A clause that names keys is a read of each key or key range (measured in eu-north-1 on
/// 2026-12-25, `docs/parity`, run 6: `units_keys`, `units_partitions`, `order_by_partitions`), and
/// one that names none a read of each of the table's partitions (`units_scan`, `units_scan_filter`,
/// `negated_key_scan`). Later pages of such a scan cost what they read (dynoxide-rs, 2026-11-30).
struct Charged<'a> {
    table: &'a Table,
    ranges: &'a KeyRanges<'a>,
    /// A scan of the table, not of an index: what those cost was not asked.
    whole_table: bool,
    /// The read this page starts with.
    first: usize,
    /// Whether this page continues another.
    continued: bool,
    last: usize,
    sizes: BTreeMap<usize, usize>,
}

impl<'a> Charged<'a> {
    fn new(table: &'a Table, index: Option<&Index>, ranges: &'a KeyRanges<'a>, start: Option<&Item>) -> Self {
        let first = start.and_then(|start| ranges.read_after(start, index.is_some())).unwrap_or_default();
        Self {
            table,
            ranges,
            whole_table: index.is_none() && ranges.count().is_none(),
            first,
            continued: start.is_some(),
            last: first,
            sizes: BTreeMap::new(),
        }
    }

    /// Records a row the page read.
    fn row(&mut self, item: &Item, size: usize) {
        let read = if self.whole_table {
            self.table.key.stored(item).segment(self.table.partitions()) as usize
        } else {
            self.ranges.read_of(item).unwrap_or_default()
        };
        self.last = read;
        *self.sizes.entry(read).or_default() += size;
    }

    /// The size of what each read took that this page made, `more` when another page follows.
    fn parts(&self, more: bool) -> Vec<usize> {
        let made = match self.ranges.count() {
            Some(_) if more => self.first..self.last + 1,
            Some(count) => self.first..count,
            None if self.whole_table && !self.continued => 0..self.table.partitions() as usize,
            None => return self.sizes.values().copied().collect(),
        };
        made.map(|read| self.sizes.get(&read).copied().unwrap_or_default()).collect()
    }
}

/// `ExecuteStatement`.
pub fn execute_statement(state: &mut State, input: &ExecuteStatementInput) -> Result<ExecuteStatementOutput> {
    // Request members are checked before the statement is parsed.
    if input.limit == Some(0) {
        return Err(invalid(
            "1 validation error detected: Value '0' at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1",
        ));
    }
    let statement = checked(&input.statement, &input.parameters)?;
    if statement.is_read() {
        return select(
            state,
            &statement,
            input.consistent_read,
            input.limit,
            input.next_token.as_deref(),
            token_binding(&input.statement, &input.parameters),
            input.return_consumed_capacity,
        );
    }
    let on_failure = input.return_values_on_condition_check_failure;
    let (mut prepared, returning) = prepare_write(state, &statement, on_failure, false).map_err(Failure::into_error)?;
    let paths = std::mem::take(&mut prepared.updated_paths);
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
        items: returned(old, new, returning, &paths),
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
                "DuplicateItemException" => "DuplicateItem",
                "ResourceNotFoundException" => "ResourceNotFound",
                _ => "ValidationError",
            };
            (code.to_owned(), service.message.clone())
        }
        other => ("ValidationError".to_owned(), other.to_string()),
    };
    BatchStatementError { code, message: Some(message), item: None }
}

/// The reason a statement DynamoDB refuses cancels its transaction for.
fn invalid_reason(error: &Error) -> CancellationReason {
    let error = statement_error(error);
    CancellationReason { code: error.code, message: error.message, item: None }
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
    for (index, request) in input.statements.iter().enumerate() {
        check_length(&request.statement, &format!("statements.{}.member.statement", index + 1))?;
    }
    let parsed: Vec<Result<Statement>> =
        input.statements.iter().map(|request| checked(&request.statement, &request.parameters)).collect();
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
    // What the failed writes tried to write, charged only when another statement ran.
    let mut failed: Vec<(String, f64)> = Vec::new();
    for (request, statement) in input.statements.iter().zip(parsed) {
        let response = match statement {
            Err(error) => refused_statement(&error, None),
            Ok(statement) if refused.contains(statement.table()) => {
                refused_statement(&table_not_found(), Some(statement.table()))
            }
            Ok(statement) if statement.is_read() => batch_read(state, &statement, request.consistent_read, &mut meter),
            Ok(statement) => {
                let table_name = statement.table().to_owned();
                match prepare_write(state, &statement, request.return_values_on_condition_check_failure, false) {
                    Ok((mut prepared, returning)) => {
                        let (new, writes) = (prepared.new.clone(), prepared.writes);
                        let paths = std::mem::take(&mut prepared.updated_paths);
                        let old = if writes {
                            apply(state, prepared, &mut meter, 1.0)
                        } else {
                            // A DELETE of a missing item is charged a write of the table.
                            if let Some(table) = state.tables.get(&table_name) {
                                meter.write(table, None, None, 1.0);
                            }
                            None
                        };
                        let item = returned(old, new, returning, &paths).into_iter().next();
                        BatchStatementResponse { error: None, table_name: Some(table_name), item }
                    }
                    Err(Failure::Condition(item)) => {
                        failed.push((table_name.clone(), 1.0));
                        BatchStatementResponse {
                            error: Some(condition_failed(item)),
                            table_name: Some(table_name),
                            item: None,
                        }
                    }
                    Err(Failure::Invalid(error)) => {
                        // Refused by its text, or by its key: nothing was tried, and only the
                        // latter names the table.
                        let of_its_key = refused_for_its_key(&error);
                        let read = names_stored_item(state, &statement);
                        let read = read
                            && !matches!((&statement, state.tables.get(&table_name)), (Statement::Update { update, .. }, Some(table))
                                if check_update_paths(update, &table.key).is_err());
                        if read && !of_its_key {
                            let units = match &statement {
                                Statement::Insert { item, .. } => write_units(item_size(item)),
                                _ => 1.0,
                            };
                            failed.push((table_name.clone(), units));
                        }
                        refused_statement(&error, (read || of_its_key).then_some(&table_name))
                    }
                }
            }
        };
        output.responses.push(response);
    }
    for (table, units) in failed {
        // Reported in its table's total, for a table another statement read or wrote.
        if meter.charged(&table) {
            meter.write_of(&table, units);
        }
    }
    output.consumed_capacity = meter.reports(input.return_consumed_capacity);
    Ok(output)
}

/// The answer to a statement of a batch that DynamoDB refuses. It names the table for a statement
/// that ran and failed, and leaves it out for one it refused before that.
fn refused_statement(error: &Error, table: Option<&str>) -> BatchStatementResponse {
    BatchStatementResponse { error: Some(statement_error(error)), table_name: table.map(str::to_owned), item: None }
}

/// Whether DynamoDB refuses a write for a key over its size limits or an update of a key
/// attribute: before it reads the item, so that it costs nothing, but naming the table.
fn refused_for_its_key(error: &Error) -> bool {
    error.as_service().is_some_and(|service| {
        [HASH_KEY_TOO_LARGE, RANGE_KEY_TOO_LARGE].contains(&service.message.as_str())
            || service.message.starts_with("One or more parameter values were invalid: Cannot update attribute ")
    })
}

/// Whether an `UPDATE`, `DELETE` or `INSERT` names an item the table holds: a refusal is then for
/// what that item is.
fn names_stored_item(state: &State, statement: &Statement) -> bool {
    addressed_item(state, statement)
        .is_some_and(|(table, key)| state.tables.get(table).is_some_and(|table| table.items.contains_key(&key)))
}

/// A `SELECT` of a batch, which reads one item by its primary key, like `GetItem`.
fn batch_read(
    state: &State,
    statement: &Statement,
    consistent: bool,
    meter: &mut CapacityMeter,
) -> BatchStatementResponse {
    let read = || -> Result<ExecuteStatementOutput> {
        let unkeyed = || {
            invalid("Select statements within BatchExecuteStatement must specify the primary key in the where clause.")
        };
        let table = state.table(statement.table())?;
        let Statement::Select { condition: Some(condition), index: None, .. } = statement else {
            return Err(unkeyed());
        };
        check_overlaps_of(&table.key, condition)?;
        let key = named_item(&table.key, condition).ok_or_else(unkeyed)?;
        for attribute in table.key.attributes() {
            key.get(&attribute.name).map_or(Ok(()), |value| check_key_type(attribute, value))?;
        }
        select(state, statement, consistent, None, None, 0, crate::types::ReturnConsumedCapacity::Total)
    };
    match read() {
        Ok(result) => {
            // Each keyed read is charged on the table, summed per table.
            if let Some(capacity) = &result.consumed_capacity {
                meter.read(statement.table(), None, capacity.capacity_units);
            }
            BatchStatementResponse {
                error: None,
                table_name: Some(statement.table().to_owned()),
                item: result.items.into_iter().next(),
            }
        }
        Err(error) => refused_statement(&error, None),
    }
}

/// A hash of a transaction's statements (an idempotency token may only be reused for the same request).
pub fn fingerprint(input: &ExecuteTransactionInput) -> u64 {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    input.transact_statements.len().hash(&mut hasher);
    for request in &input.transact_statements {
        let ParameterizedStatement { statement, parameters, consistent_read, return_values_on_condition_check_failure } =
            request;
        statement.hash(&mut hasher);
        parameters.len().hash(&mut hasher);
        // The values themselves: the `Debug` text of a binary one says how long it is, not what it holds.
        for parameter in parameters {
            hash_value(parameter, &mut hasher);
        }
        consistent_read.hash(&mut hasher);
        return_values_on_condition_check_failure.hash(&mut hasher);
    }
    hasher.finish()
}

/// DynamoDB's refusal of a whole transaction for its statement `index`.
fn refused_member(index: usize, error: Error) -> Error {
    match error {
        Error::Service(service) => {
            invalid(format!("Validation failed in TransactStatements[{index}]: {}", service.message))
        }
        other => other,
    }
}

/// Checks how a statement of a transaction names its item: a `SELECT` by the primary key alone,
/// and an `UPDATE` or `DELETE` with values a key can have. Whether the key is of another type than
/// the table's, which cancels the transaction.
fn check_transaction_key(table: &Table, statement: &Statement) -> Result<bool> {
    let differs = |attribute: &KeyAttribute, value: &AttributeValue| value.value_type() != attribute.kind.value_type();
    match statement {
        Statement::Insert { .. } => Ok(false),
        Statement::Select { condition, .. } => {
            if let Some(condition) = condition {
                check_overlaps_of(&table.key, condition)?;
            }
            let key = condition.as_ref().and_then(|condition| named_item(&table.key, condition)).ok_or_else(|| {
                invalid("Select statements within ExecuteTransaction must specify the primary key in the where clause.")
            })?;
            Ok(table
                .key
                .attributes()
                .any(|attribute| key.get(&attribute.name).is_some_and(|value| differs(attribute, value))))
        }
        Statement::Update { condition, .. } | Statement::Delete { condition, .. } => {
            let mut mismatched = false;
            for (attribute, value) in named_keys(&table.key, condition).flatten() {
                if !value.is_key_scalar() {
                    check_key_type(&attribute, &value)?;
                }
                mismatched |= differs(&attribute, &value);
            }
            Ok(mismatched)
        }
    }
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
        && (token.is_empty() || token.chars().count() > 36)
    {
        let bound = if token.is_empty() { "greater than or equal to 1" } else { "less than or equal to 36" };
        return Err(invalid(format!(
            "1 validation error detected: Value '{token}' at 'clientRequestToken' failed to satisfy constraint: Member must have length {bound}"
        )));
    }
    for (index, request) in input.transact_statements.iter().enumerate() {
        check_length(&request.statement, &format!("transactStatements.{}.member.statement", index + 1))?;
    }
    let mut statements = Vec::with_capacity(input.transact_statements.len());
    for (index, request) in input.transact_statements.iter().enumerate() {
        let refused = |message: &str| refused_member(index, invalid(message));
        let statement =
            checked(&request.statement, &request.parameters).map_err(|error| refused_member(index, error))?;
        match &statement {
            Statement::Update { returning, .. } | Statement::Delete { returning, .. }
                if *returning != Returning::None =>
            {
                return Err(refused("RETURNING clause is not supported in ExecuteTransaction."));
            }
            Statement::Select { index: Some(_), .. } => {
                return Err(refused("Reads on indices are not supported within transactions."));
            }
            _ => {}
        }
        statements.push(statement);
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
    let mut mismatched = Vec::with_capacity(statements.len());
    for (index, statement) in statements.iter().enumerate() {
        mismatched.push(match state.tables.get(statement.table()) {
            Some(table) => check_transaction_key(table, statement).map_err(|error| refused_member(index, error))?,
            None => false,
        });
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
    for (index, statement) in statements.iter().enumerate() {
        if let Statement::Select { projection: Some(paths), .. } = statement {
            check_projection(paths).map_err(|error| refused_member(index, error))?;
        }
    }
    // A key of another type than the table's cancels the transaction before anything else is
    // looked at.
    if mismatched.contains(&true) {
        let reasons = mismatched.into_iter().map(|mismatched| {
            if !mismatched {
                return CancellationReason::none();
            }
            CancellationReason { code: "ValidationError".into(), message: Some(KEY_MISMATCH.into()), item: None }
        });
        return Err(ServiceError::transaction_canceled(reasons.collect()).into());
    }
    let refused = refused_tables(state, statements.iter());
    let mut output = ExecuteTransactionOutput::default();
    let mut meter = CapacityMeter::default();
    if reads > 0 {
        // A read of a missing table cancels the transaction, like a write of one: reason
        // ResourceNotFound, None for the others (measured in eu-north-1 on 2026-10-31,
        // docs/parity).
        let mut reasons = Vec::new();
        for statement in &statements {
            match state.tables.get(statement.table()).filter(|table| !refused.contains(&table.name)) {
                Some(_) => reasons.push(CancellationReason::none()),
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
            let Statement::Select { table, condition, .. } = statement else { continue };
            let table = state.table(table)?;
            let mode = crate::types::ReturnConsumedCapacity::None;
            // An empty key has the message of an action that writes one (docs/parity, run 6,
            // empty_key_transaction; a transaction of reads was not asked).
            let key = condition.as_ref().and_then(|condition| named_item(&table.key, condition));
            let checked = key.map_or(Ok(()), |key| table.key.exact_key(&key).map(|_| ()));
            let read = checked.and_then(|()| select(state, statement, true, None, None, 0, mode));
            let item = match read {
                Ok(output) => output.items.into_iter().next(),
                Err(error) => {
                    reasons[output.responses.len()] = invalid_reason(&error);
                    None
                }
            };
            // A transactional read: 2 units per 4 KB of the item, on the table.
            meter.read(&table.name, None, 2.0 * read_units(item.as_ref().map_or(0, item_size), true));
            output.responses.push(item);
        }
        if reasons.iter().any(|reason| reason.code != "None") {
            return Err(ServiceError::transaction_canceled(reasons).into());
        }
        output.consumed_capacity = meter.reports(input.return_consumed_capacity);
        return Ok(output);
    }
    let mut prepared = Vec::new();
    let mut reasons = Vec::new();
    let mut unmet_deletes = Vec::new();
    let mut canceled = false;
    for (statement, request) in statements.iter().zip(&input.transact_statements) {
        let result = if refused.contains(statement.table()) {
            Err(Failure::Invalid(table_not_found()))
        } else {
            prepare_write(state, statement, request.return_values_on_condition_check_failure, true)
        };
        match result {
            Ok((write, _)) => {
                // A DELETE of a missing item does nothing, and its condition failed when another
                // statement cancels the transaction.
                let unmet = !write.writes
                    && matches!(statement, Statement::Delete { condition, table, .. }
                        if state.tables.get(table).is_some_and(|table| asks_more_than_the_key(&table.key, condition)));
                if unmet {
                    unmet_deletes.push(reasons.len());
                }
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
                reasons.push(invalid_reason(&error));
            }
        }
    }
    if canceled {
        for index in unmet_deletes {
            reasons[index].code = "ConditionalCheckFailed".into();
            reasons[index].message = Some("The conditional request failed".into());
        }
        if let Some((token, fingerprint)) = token {
            state.tokens.record(token, fingerprint, current, None);
        }
        return Err(ServiceError::transaction_canceled(reasons).into());
    }
    for write in prepared {
        if write.writes {
            apply(state, write, &mut meter, 2.0);
        } else if let Some(table) = state.tables.get(&write.table) {
            // A DELETE of a missing item is charged a write of the table.
            meter.write(table, None, None, 2.0);
        }
    }
    if let Some((token, fingerprint)) = token {
        state.tokens.record(token, fingerprint, current, Some(Vec::new()));
    }
    output.consumed_capacity = meter.reports(input.return_consumed_capacity);
    Ok(output)
}
