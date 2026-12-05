//! Pure-Rust PostgreSQL-compatible SQL engine (`sqlparser` AST + typed 3-valued expression
//! evaluator + relational query engine + `pg_catalog`/`information_schema`) running over
//! Alakir Mini-Neon's 4 KiB slotted pages and Multi-Raft Safekeeper WAL.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;

use alakir_core::safekeeper::Lsn;
use serde::{Deserialize, Serialize};
use sqlparser::ast::{
    self, BinaryOperator, DataType, Expr, FunctionArg, FunctionArgExpr, FunctionArguments,
    GroupByExpr, Ident, JoinConstraint, JoinOperator, ObjectName, OrderByExpr, Query, Select,
    SelectItem, SetExpr, SetOperator, SetQuantifier, Statement, TableFactor, UnaryOperator, Value,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

/// PostgreSQL-compatible error with standard 5-character SQLSTATE code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlError {
    pub code: &'static str,
    pub message: String,
}

impl SqlError {
    pub fn new(code: &'static str, msg: impl Into<String>) -> Self {
        Self {
            code,
            message: msg.into(),
        }
    }
    pub fn syntax(msg: impl Into<String>) -> Self {
        Self::new("42601", msg)
    }
    pub fn undefined_table(name: &str) -> Self {
        Self::new("42P01", format!("relation \"{name}\" does not exist"))
    }
    pub fn duplicate_table(name: &str) -> Self {
        Self::new("42P07", format!("relation \"{name}\" already exists"))
    }
    pub fn undefined_column(name: &str) -> Self {
        Self::new("42703", format!("column \"{name}\" does not exist"))
    }
    pub fn unique_violation(constraint: &str) -> Self {
        Self::new(
            "23505",
            format!("duplicate key value violates unique constraint \"{constraint}\""),
        )
    }
    pub fn not_null_violation(col: &str) -> Self {
        Self::new(
            "23502",
            format!("null value in column \"{col}\" violates not-null constraint"),
        )
    }
    pub fn check_violation(tbl: &str, expr: &str) -> Self {
        Self::new(
            "23514",
            format!("new row for relation \"{tbl}\" violates check constraint \"{expr}\""),
        )
    }
    pub fn division_by_zero() -> Self {
        Self::new("22012", "division by zero")
    }
    pub fn data_exception(msg: impl Into<String>) -> Self {
        Self::new("22P02", msg)
    }
    pub fn serialization_failure(msg: impl Into<String>) -> Self {
        Self::new("40001", msg)
    }
    pub fn in_failed_tx() -> Self {
        Self::new(
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block",
        )
    }
    pub fn feature_not_supported(msg: impl Into<String>) -> Self {
        Self::new("0A000", msg)
    }
}

impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

/// Core SQL column types (backwards-compatible with existing `Catalog` JSON pages).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum SqlType {
    Int,
    BigInt,
    Float,
    Bool,
    #[default]
    Text,
    Timestamptz,
    Jsonb,
    TextArray,
}

impl SqlType {
    pub fn from_ast(dt: &DataType) -> Self {
        match dt {
            DataType::TinyInt(_)
            | DataType::SmallInt(_)
            | DataType::MediumInt(_)
            | DataType::Int(_)
            | DataType::Integer(_)
            | DataType::Int2(_)
            | DataType::Int4(_) => Self::Int,
            DataType::BigInt(_) | DataType::Int8(_) | DataType::Int64 => Self::BigInt,
            DataType::Float(_)
            | DataType::Float4
            | DataType::Float8
            | DataType::Float64
            | DataType::Real
            | DataType::Double(_)
            | DataType::DoublePrecision
            | DataType::Numeric(_)
            | DataType::Decimal(_)
            | DataType::Dec(_) => Self::Float,
            DataType::Boolean | DataType::Bool => Self::Bool,
            DataType::Timestamp(_, _) | DataType::Datetime(_) => Self::Timestamptz,
            DataType::JSON | DataType::JSONB => Self::Jsonb,
            DataType::Array(_) => Self::TextArray,
            DataType::Custom(name, _) => {
                let s = obj_name_last(name);
                if matches!(
                    s.as_str(),
                    "serial" | "serial4" | "int" | "int4" | "integer"
                ) {
                    Self::Int
                } else if matches!(s.as_str(), "bigserial" | "serial8" | "bigint" | "int8") {
                    Self::BigInt
                } else if matches!(s.as_str(), "bool" | "boolean") {
                    Self::Bool
                } else if matches!(
                    s.as_str(),
                    "float" | "float4" | "float8" | "double" | "real" | "numeric" | "decimal"
                ) {
                    Self::Float
                } else if matches!(s.as_str(), "timestamptz" | "timestamp") {
                    Self::Timestamptz
                } else if matches!(s.as_str(), "jsonb" | "json") {
                    Self::Jsonb
                } else {
                    Self::Text
                }
            }
            _ => Self::Text,
        }
    }

    pub fn pg_type_name(self) -> &'static str {
        match self {
            Self::Int => "integer",
            Self::BigInt => "bigint",
            Self::Float => "double precision",
            Self::Bool => "boolean",
            Self::Text => "text",
            Self::Timestamptz => "timestamp with time zone",
            Self::Jsonb => "jsonb",
            Self::TextArray => "text[]",
        }
    }

    pub fn pg_oid(self) -> u32 {
        match self {
            Self::Bool => 16,
            Self::BigInt => 20,
            Self::Int => 23,
            Self::Text => 25,
            Self::Float => 701,
            Self::TextArray => 1009,
            Self::Timestamptz => 1184,
            Self::Jsonb => 3802,
        }
    }
}

/// Strongly-typed SQL runtime value with PostgreSQL 3-valued logic semantics.
#[derive(Debug, Clone)]
pub enum SqlVal {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
    /// PostgreSQL microseconds since `2000-01-01 00:00:00 UTC`.
    Timestamptz(i64),
    /// PostgreSQL calendar interval (`months` + `micros`, where 1 day = 86_400_000_000 micros).
    Interval {
        months: i32,
        micros: i64,
    },
    /// PostgreSQL typed array preserving element `SqlVal` types.
    Array(Vec<SqlVal>),
    /// Canonical PostgreSQL JSONB value.
    Jsonb(serde_json::Value),
}

impl SqlVal {
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Null => None,
            Self::Bool(b) => Some(*b),
            Self::Int(n) => Some(*n != 0),
            Self::Text(s) => parse_pg_bool(s),
            Self::Float(f) => Some(*f != 0.0),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Int(n) => Some(*n as f64),
            Self::Float(f) => Some(*f),
            Self::Text(s) => s.trim().parse::<f64>().ok(),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(n) => Some(*n),
            Self::Float(f) => Some(f.round() as i64),
            Self::Bool(b) => Some(i64::from(*b)),
            Self::Text(s) => s.trim().parse::<i64>().ok(),
            _ => None,
        }
    }

    pub fn as_timestamptz_micros(&self) -> Option<i64> {
        match self {
            Self::Timestamptz(us) => Some(*us),
            Self::Text(s) => parse_pg_timestamptz_to_pg_micros(s),
            _ => None,
        }
    }

    pub fn as_interval(&self) -> Option<(i32, i64)> {
        match self {
            Self::Interval { months, micros } => Some((*months, *micros)),
            Self::Text(s) => parse_pg_interval(s),
            _ => None,
        }
    }

    pub fn coerce(self, ty: SqlType) -> Result<Self, SqlError> {
        if self.is_null() {
            return Ok(Self::Null);
        }
        match ty {
            SqlType::Int | SqlType::BigInt => match self {
                Self::Int(n) => Ok(Self::Int(n)),
                Self::Float(f) => Ok(Self::Int(f.round() as i64)),
                Self::Bool(b) => Ok(Self::Int(i64::from(b))),
                Self::Text(s) => s
                    .trim()
                    .parse::<i64>()
                    .or_else(|_| s.trim().parse::<f64>().map(|f| f.round() as i64))
                    .map(Self::Int)
                    .map_err(|_| {
                        SqlError::data_exception(format!(
                            "invalid input syntax for type integer: \"{s}\""
                        ))
                    }),
                other => Err(SqlError::data_exception(format!(
                    "cannot cast {other:?} to integer"
                ))),
            },
            SqlType::Float => match self {
                Self::Float(f) => Ok(Self::Float(f)),
                Self::Int(n) => Ok(Self::Float(n as f64)),
                Self::Text(s) => s.trim().parse::<f64>().map(Self::Float).map_err(|_| {
                    SqlError::data_exception(format!(
                        "invalid input syntax for type double precision: \"{s}\""
                    ))
                }),
                other => Err(SqlError::data_exception(format!(
                    "cannot cast {other:?} to double precision"
                ))),
            },
            SqlType::Bool => match self {
                Self::Bool(b) => Ok(Self::Bool(b)),
                Self::Int(n) => Ok(Self::Bool(n != 0)),
                Self::Text(s) => parse_pg_bool(&s).map(Self::Bool).ok_or_else(|| {
                    SqlError::data_exception(format!(
                        "invalid input syntax for type boolean: \"{s}\""
                    ))
                }),
                other => Err(SqlError::data_exception(format!(
                    "cannot cast {other:?} to boolean"
                ))),
            },
            SqlType::Timestamptz => match self {
                Self::Timestamptz(us) => Ok(Self::Timestamptz(us)),
                Self::Text(s) => Ok(parse_pg_timestamptz_to_pg_micros(&s)
                    .map(Self::Timestamptz)
                    .unwrap_or(Self::Text(s))),
                other => Ok(Self::Text(other.to_pg_text().unwrap_or_default())),
            },
            SqlType::Jsonb => match self {
                Self::Jsonb(v) => Ok(Self::Jsonb(v)),
                Self::Text(s) => match serde_json::from_str::<serde_json::Value>(&s) {
                    Ok(v) => Ok(Self::Jsonb(v)),
                    Err(_) => Ok(Self::Text(s)),
                },
                Self::Bool(b) => Ok(Self::Jsonb(serde_json::Value::Bool(b))),
                Self::Int(n) => Ok(Self::Jsonb(serde_json::Value::Number(n.into()))),
                Self::Float(f) => Ok(serde_json::Number::from_f64(f)
                    .map_or(Self::Null, |n| Self::Jsonb(serde_json::Value::Number(n)))),
                other => Ok(Self::Text(other.to_pg_text().unwrap_or_default())),
            },
            SqlType::TextArray => match self {
                Self::Array(elems) => Ok(Self::Array(elems)),
                Self::Text(s) => {
                    let elems = parse_pg_array_text(&s)
                        .into_iter()
                        .map(|e| {
                            if e == "NULL" {
                                Self::Null
                            } else {
                                Self::Text(e)
                            }
                        })
                        .collect();
                    Ok(Self::Array(elems))
                }
                other => Ok(Self::Text(other.to_pg_text().unwrap_or_default())),
            },
            SqlType::Text => Ok(Self::Text(self.to_pg_text().unwrap_or_default())),
        }
    }

    pub fn from_stored(raw: Option<&str>, ty: SqlType) -> Self {
        let Some(s) = raw else {
            return Self::Null;
        };
        match ty {
            SqlType::Int | SqlType::BigInt => s
                .trim()
                .parse::<i64>()
                .map(Self::Int)
                .unwrap_or_else(|_| Self::Text(s.to_string())),
            SqlType::Float => s
                .trim()
                .parse::<f64>()
                .map(Self::Float)
                .unwrap_or_else(|_| Self::Text(s.to_string())),
            SqlType::Bool => parse_pg_bool(s)
                .map(Self::Bool)
                .unwrap_or_else(|| Self::Text(s.to_string())),
            SqlType::Timestamptz => parse_pg_timestamptz_to_pg_micros(s)
                .map(Self::Timestamptz)
                .unwrap_or_else(|| Self::Text(s.to_string())),
            SqlType::Jsonb => serde_json::from_str::<serde_json::Value>(s)
                .map(Self::Jsonb)
                .unwrap_or_else(|_| Self::Text(s.to_string())),
            SqlType::TextArray => {
                let elems = parse_pg_array_text(s)
                    .into_iter()
                    .map(|e| {
                        if e == "NULL" {
                            Self::Null
                        } else {
                            Self::Text(e)
                        }
                    })
                    .collect();
                Self::Array(elems)
            }
            SqlType::Text => Self::Text(s.to_string()),
        }
    }

    pub fn to_pg_text(&self) -> Option<String> {
        match self {
            Self::Null => None,
            Self::Bool(b) => Some(if *b { "t" } else { "f" }.to_string()),
            Self::Int(n) => Some(n.to_string()),
            Self::Float(f) => {
                if *f == 0.0 {
                    Some("0".to_string())
                } else {
                    Some(format!("{f}"))
                }
            }
            Self::Text(s) => Some(s.clone()),
            Self::Timestamptz(us) => Some(format_pg_micros_timestamptz(*us)),
            Self::Interval { months, micros } => Some(format_pg_interval(*months, *micros)),
            Self::Array(elems) => {
                let strs: Vec<String> = elems
                    .iter()
                    .map(|v| v.to_pg_text().unwrap_or_else(|| "NULL".into()))
                    .collect();
                Some(format_pg_array_text(&strs))
            }
            Self::Jsonb(v) => Some(format_pg_jsonb(v)),
        }
    }

    pub fn to_stored(&self) -> Option<String> {
        self.to_pg_text()
    }

    /// 3-valued comparison (`None` if either operand is `NULL`).
    pub fn cmp_3val(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Null, _) | (_, Self::Null) => None,
            (Self::Int(a), Self::Int(b)) => Some(a.cmp(b)),
            (Self::Int(a), Self::Float(b)) => (*a as f64).partial_cmp(b),
            (Self::Float(a), Self::Int(b)) => a.partial_cmp(&(*b as f64)),
            (Self::Float(a), Self::Float(b)) => a.partial_cmp(b),
            (Self::Bool(a), Self::Bool(b)) => Some(a.cmp(b)),
            (Self::Timestamptz(a), Self::Timestamptz(b)) => Some(a.cmp(b)),
            (Self::Timestamptz(a), Self::Text(b)) => {
                if let Some(bu) = parse_pg_timestamptz_to_pg_micros(b) {
                    Some(a.cmp(&bu))
                } else {
                    Some(format_pg_micros_timestamptz(*a).cmp(b))
                }
            }
            (Self::Text(a), Self::Timestamptz(b)) => {
                if let Some(au) = parse_pg_timestamptz_to_pg_micros(a) {
                    Some(au.cmp(b))
                } else {
                    Some(a.cmp(&format_pg_micros_timestamptz(*b)))
                }
            }
            (
                Self::Interval {
                    months: m1,
                    micros: u1,
                },
                Self::Interval {
                    months: m2,
                    micros: u2,
                },
            ) => {
                let t1 = (*m1 as i128) * 30 * 86_400_000_000 + (*u1 as i128);
                let t2 = (*m2 as i128) * 30 * 86_400_000_000 + (*u2 as i128);
                Some(t1.cmp(&t2))
            }
            (Self::Text(a), Self::Text(b)) => Some(a.cmp(b)),
            // Allow numeric/bool text coercion when comparing against legacy untyped tables.
            (Self::Int(a), Self::Text(b)) => {
                if let Ok(bi) = b.trim().parse::<i64>() {
                    Some(a.cmp(&bi))
                } else if let Ok(bf) = b.trim().parse::<f64>() {
                    (*a as f64).partial_cmp(&bf)
                } else {
                    Some(a.to_string().cmp(b))
                }
            }
            (Self::Text(a), Self::Int(b)) => {
                if let Ok(ai) = a.trim().parse::<i64>() {
                    Some(ai.cmp(b))
                } else if let Ok(af) = a.trim().parse::<f64>() {
                    af.partial_cmp(&(*b as f64))
                } else {
                    Some(a.cmp(&b.to_string()))
                }
            }
            (Self::Float(a), Self::Text(b)) => b
                .trim()
                .parse::<f64>()
                .ok()
                .and_then(|bf| a.partial_cmp(&bf))
                .or_else(|| Some(a.to_string().cmp(b))),
            (Self::Text(a), Self::Float(b)) => a
                .trim()
                .parse::<f64>()
                .ok()
                .and_then(|af| af.partial_cmp(b))
                .or_else(|| Some(a.cmp(&b.to_string()))),
            (Self::Bool(a), Self::Text(b)) => parse_pg_bool(b).map(|bb| a.cmp(&bb)),
            (Self::Text(a), Self::Bool(b)) => parse_pg_bool(a).map(|ab| ab.cmp(b)),
            (a, b) => Some(
                a.to_pg_text()
                    .unwrap_or_default()
                    .cmp(&b.to_pg_text().unwrap_or_default()),
            ),
        }
    }

    /// Total ordering for sorting / GROUP BY / DISTINCT / set ops (`Null` sorts largest, matching PG ASC NULLS LAST).
    pub fn cmp_total(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Null, _) => Ordering::Greater,
            (_, Self::Null) => Ordering::Less,
            _ => self.cmp_3val(other).unwrap_or(Ordering::Equal),
        }
    }
}

impl PartialEq for SqlVal {
    fn eq(&self, other: &Self) -> bool {
        self.cmp_total(other) == Ordering::Equal
    }
}
impl Eq for SqlVal {}
impl PartialOrd for SqlVal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for SqlVal {
    fn cmp(&self, other: &Self) -> Ordering {
        self.cmp_total(other)
    }
}

fn parse_pg_bool(s: &str) -> Option<bool> {
    match s.trim().to_ascii_lowercase().as_str() {
        "t" | "true" | "1" | "yes" | "y" | "on" => Some(true),
        "f" | "false" | "0" | "no" | "n" | "off" => Some(false),
        _ => None,
    }
}

/// Foreign key referential action (`ON DELETE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum FkAction {
    #[default]
    NoAction,
    Cascade,
    SetNull,
}

/// Persisted foreign key constraint metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForeignKeyMeta {
    pub cols: Vec<String>,
    pub ref_table: String,
    pub ref_cols: Vec<String>,
    #[serde(default)]
    pub on_delete: FkAction,
}

/// Persisted secondary / unique / partial B-tree index definition stored in `TableMeta`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexMeta {
    pub name: String,
    pub columns: Vec<String>,
    #[serde(default)]
    pub unique: bool,
    /// Optional SQL predicate string for partial indexes (`CREATE INDEX ... WHERE <predicate>`).
    #[serde(default)]
    pub predicate: Option<String>,
    /// Optional Mini-Neon relation ID storing this index's 4 KiB paged B+Tree (`PageId(rel, blkno)`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_rel_id: Option<u32>,
}

/// Persisted table metadata stored on `CATALOG_PAGE` (`PageId(0, 0)`).
/// All new fields have `#[serde(default)]` for 100% compatibility with existing pages!
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TableMeta {
    pub rel_id: u32,
    pub columns: Vec<String>,
    #[serde(default)]
    pub col_types: Vec<SqlType>,
    #[serde(default)]
    pub col_defaults: BTreeMap<String, String>,
    #[serde(default)]
    pub col_generated: BTreeMap<String, String>,
    #[serde(default)]
    pub not_null_cols: BTreeSet<String>,
    pub serial_col: Option<String>,
    pub primary_key: Option<String>,
    #[serde(default)]
    pub primary_key_cols: Vec<String>,
    /// Optional Mini-Neon relation ID storing the Primary Key's 4 KiB paged B+Tree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pk_index_rel_id: Option<u32>,
    #[serde(default)]
    pub unique_constraints: Vec<Vec<String>>,
    #[serde(default)]
    pub indexes: Vec<IndexMeta>,
    #[serde(default)]
    pub check_constraints: Vec<String>,
    #[serde(default)]
    pub foreign_keys: Vec<ForeignKeyMeta>,
    pub next_rowid: i64,
    pub nblocks: u32,
}

impl TableMeta {
    pub fn col_type(&self, col: &str) -> SqlType {
        self.columns
            .iter()
            .position(|c| c == col)
            .and_then(|i| self.col_types.get(i).copied())
            .unwrap_or(SqlType::Text)
    }

    pub fn effective_pk_cols(&self) -> Vec<String> {
        if !self.primary_key_cols.is_empty() {
            self.primary_key_cols.clone()
        } else if let Some(pk) = &self.primary_key {
            vec![pk.clone()]
        } else {
            Vec::new()
        }
    }

    pub fn all_unique_key_sets(&self) -> Vec<(String, Vec<String>)> {
        let mut sets = Vec::new();
        let pk = self.effective_pk_cols();
        if !pk.is_empty() {
            sets.push(("pkey".to_string(), pk));
        }
        for (i, u) in self.unique_constraints.iter().enumerate() {
            if !u.is_empty() {
                sets.push((format!("unique_{i}"), u.clone()));
            }
        }
        sets
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Catalog {
    pub next_rel_id: u32,
    pub tables: BTreeMap<String, TableMeta>,
    #[serde(default)]
    pub views: BTreeMap<String, String>,
}

impl Default for Catalog {
    fn default() -> Self {
        Self {
            next_rel_id: 1,
            tables: BTreeMap::new(),
            views: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HeapPage {
    pub rows: Vec<BTreeMap<String, Option<String>>>,
    /// Stamped `true` by Release N+ on every heap write so `N` deterministically detects any
    /// `N-1` DML write during mixed-version rolling rollbacks (`N-1` omits unknown fields -> `false`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub btree_synced: bool,
}

/// Evaluated tabular result of a relational query.
#[derive(Debug, Clone)]
pub struct Relation {
    /// `(optional_table_qualifier, column_name)` for each column.
    pub schema: Vec<(Option<String>, String)>,
    pub rows: Vec<Vec<SqlVal>>,
}

impl Relation {
    pub fn empty() -> Self {
        Self {
            schema: Vec::new(),
            rows: Vec::new(),
        }
    }

    pub fn column_names(&self) -> Vec<String> {
        self.schema.iter().map(|(_, c)| c.clone()).collect()
    }

    pub fn to_pg_rows(&self) -> Vec<Vec<Option<String>>> {
        self.rows
            .iter()
            .map(|r| r.iter().map(SqlVal::to_pg_text).collect())
            .collect()
    }

    /// Infer PostgreSQL wire type OIDs for each column (`RowDescription`) so typed drivers
    /// like Go `pgx/v5` scan `int64`, `bool`, `float64`, `time.Time`, `[]string`, and `jsonb`.
    pub fn infer_pg_oids(&self, catalog: &Catalog) -> Vec<u32> {
        self.schema
            .iter()
            .enumerate()
            .map(|(i, (qual, col))| {
                // First check exact catalog column type if qualifier matches a table.
                if let Some(q) = qual
                    && let Some(meta) = catalog.tables.get(q)
                    && meta.columns.contains(col)
                {
                    return meta.col_type(col).pg_oid();
                }
                // Next infer from non-null runtime values.
                for r in &self.rows {
                    match r.get(i) {
                        Some(SqlVal::Int(_)) => return SqlType::BigInt.pg_oid(),
                        Some(SqlVal::Float(_)) => return SqlType::Float.pg_oid(),
                        Some(SqlVal::Bool(_)) => return SqlType::Bool.pg_oid(),
                        Some(SqlVal::Timestamptz(_)) => return SqlType::Timestamptz.pg_oid(),
                        Some(SqlVal::Interval { .. }) => return 1186,
                        Some(SqlVal::Jsonb(_)) => return SqlType::Jsonb.pg_oid(),
                        Some(SqlVal::Array(elems)) => {
                            if !elems.is_empty()
                                && elems
                                    .iter()
                                    .all(|e| matches!(e, SqlVal::Int(_) | SqlVal::Null))
                            {
                                return 1016; // INT8ARRAYOID
                            }
                            return SqlType::TextArray.pg_oid();
                        }
                        Some(SqlVal::Text(s)) => {
                            if s.starts_with('{') && s.ends_with('}') && !s.contains(':') {
                                // Check if any table has this column as TextArray.
                                if catalog.tables.values().any(|m| {
                                    m.columns.contains(col) && m.col_type(col) == SqlType::TextArray
                                }) {
                                    return SqlType::TextArray.pg_oid();
                                }
                            }
                            // Check if unique table column type is Timestamptz or Jsonb.
                            let mut matched: Option<SqlType> = None;
                            for m in catalog.tables.values() {
                                if m.columns.contains(col) {
                                    let t = m.col_type(col);
                                    if matches!(
                                        t,
                                        SqlType::Timestamptz | SqlType::Jsonb | SqlType::TextArray
                                    ) {
                                        matched = Some(t);
                                        break;
                                    }
                                }
                            }
                            if let Some(t) = matched {
                                return t.pg_oid();
                            }
                            return SqlType::Text.pg_oid();
                        }
                        _ => continue,
                    }
                }
                // Empty result set or all NULLs: look up unambiguous column name across catalog.
                let mut found: Option<SqlType> = None;
                for m in catalog.tables.values() {
                    if m.columns.contains(col) {
                        let t = m.col_type(col);
                        if found.is_none() {
                            found = Some(t);
                        } else if found != Some(t) {
                            found = None;
                            break;
                        }
                    }
                }
                found.map_or(SqlType::Text.pg_oid(), SqlType::pg_oid)
            })
            .collect()
    }
}

/// Stored column map for one heap row (`column_name -> Option<encoded_value>`).
pub type StoredRow = BTreeMap<String, Option<String>>;
/// Zero-clone shared table row slice passed into `QueryContext`.
pub type SharedTableRows = Arc<Vec<StoredRow>>;

/// Synchronous snapshot of a branch's tables & metadata passed into the pure query evaluator.
pub struct QueryContext<'a> {
    pub db_name: &'a str,
    pub branch_name: &'a str,
    pub lsn: Lsn,
    pub catalog: &'a Catalog,
    /// Shared zero-clone table row slices keyed by lowercase table name.
    pub table_rows: BTreeMap<String, SharedTableRows>,
    /// Optional per-alias index-pre-filtered row slices (keyed by lowercase FROM/JOIN qualifier).
    /// Checked before `table_rows` in `load_relation`, enabling self-joins (`lexical_forms AS a
    /// JOIN lexical_forms AS b`) to carry distinct narrow index slices per alias!
    pub alias_rows: BTreeMap<String, SharedTableRows>,
    pub ctes: BTreeMap<String, Relation>,
}

impl<'a> QueryContext<'a> {
    pub fn with_cte(&self, name: String, rel: Relation) -> QueryContext<'a> {
        let mut ctes = self.ctes.clone();
        ctes.insert(name, rel);
        QueryContext {
            db_name: self.db_name,
            branch_name: self.branch_name,
            lsn: self.lsn,
            catalog: self.catalog,
            table_rows: self.table_rows.clone(),
            alias_rows: self.alias_rows.clone(),
            ctes,
        }
    }

    pub fn load_relation(
        &self,
        raw_name: &ObjectName,
        alias: Option<&str>,
    ) -> Result<Relation, SqlError> {
        let parts: Vec<String> = raw_name
            .0
            .iter()
            .map(|p| p.to_string().trim_matches('"').to_ascii_lowercase())
            .collect();
        let (schema_prefix, tbl) = if parts.len() >= 2 {
            (
                Some(parts[parts.len() - 2].as_str()),
                parts[parts.len() - 1].as_str(),
            )
        } else {
            (None, parts.first().map(String::as_str).unwrap_or(""))
        };
        let qual = alias.unwrap_or(tbl).to_string();

        // 1. Virtual `information_schema` & `pg_catalog` tables for psql / ORM / driver compat!
        if let Some(virt) = self.load_virtual_catalog(schema_prefix, tbl, &qual) {
            return Ok(virt);
        }

        // 2. Active CTEs (WITH ...).
        if schema_prefix.is_none()
            && let Some(cte_rel) = self.ctes.get(tbl)
        {
            let schema = cte_rel
                .schema
                .iter()
                .map(|(_, c)| (Some(qual.clone()), c.clone()))
                .collect();
            return Ok(Relation {
                schema,
                rows: cte_rel.rows.clone(),
            });
        }

        // 3. Stored views (`CREATE VIEW`).
        if let Some(view_sql) = self.catalog.views.get(tbl) {
            let stmts = parse_pg_sql(view_sql)?;
            if let Some(Statement::Query(q)) = stmts.into_iter().next() {
                let rel = eval_query(self, &q)?;
                let schema = rel
                    .schema
                    .iter()
                    .map(|(_, c)| (Some(qual.clone()), c.clone()))
                    .collect();
                return Ok(Relation {
                    schema,
                    rows: rel.rows,
                });
            }
        }

        // 4. User tables in `Catalog`.
        let meta = self
            .catalog
            .tables
            .get(tbl)
            .ok_or_else(|| SqlError::undefined_table(tbl))?;
        let schema: Vec<(Option<String>, String)> = meta
            .columns
            .iter()
            .map(|c| (Some(qual.clone()), c.clone()))
            .collect();
        let raw_rows = self
            .alias_rows
            .get(&qual)
            .or_else(|| self.table_rows.get(tbl))
            .map(|v| v.as_slice())
            .unwrap_or(&[]);
        let mut rows = Vec::with_capacity(raw_rows.len());
        for r in raw_rows {
            let mut vals = Vec::with_capacity(meta.columns.len());
            for (idx, col) in meta.columns.iter().enumerate() {
                let ty = meta.col_types.get(idx).copied().unwrap_or(SqlType::Text);
                let cell = r.get(col).and_then(|v| v.as_deref());
                vals.push(SqlVal::from_stored(cell, ty));
            }
            rows.push(vals);
        }
        Ok(Relation { schema, rows })
    }

    fn load_virtual_catalog(
        &self,
        schema_prefix: Option<&str>,
        tbl: &str,
        qual: &str,
    ) -> Option<Relation> {
        let q = Some(qual.to_string());
        match (schema_prefix, tbl) {
            (Some("information_schema"), "tables") => {
                let schema = vec![
                    (q.clone(), "table_catalog".into()),
                    (q.clone(), "table_schema".into()),
                    (q.clone(), "table_name".into()),
                    (q.clone(), "table_type".into()),
                ];
                let mut rows = Vec::new();
                for name in self.catalog.tables.keys() {
                    rows.push(vec![
                        SqlVal::Text(self.db_name.to_string()),
                        SqlVal::Text("public".into()),
                        SqlVal::Text(name.clone()),
                        SqlVal::Text("BASE TABLE".into()),
                    ]);
                }
                for name in self.catalog.views.keys() {
                    rows.push(vec![
                        SqlVal::Text(self.db_name.to_string()),
                        SqlVal::Text("public".into()),
                        SqlVal::Text(name.clone()),
                        SqlVal::Text("VIEW".into()),
                    ]);
                }
                Some(Relation { schema, rows })
            }
            (Some("information_schema"), "columns") => {
                let schema = vec![
                    (q.clone(), "table_catalog".into()),
                    (q.clone(), "table_schema".into()),
                    (q.clone(), "table_name".into()),
                    (q.clone(), "column_name".into()),
                    (q.clone(), "ordinal_position".into()),
                    (q.clone(), "is_nullable".into()),
                    (q.clone(), "data_type".into()),
                ];
                let mut rows = Vec::new();
                for (tname, meta) in &self.catalog.tables {
                    for (idx, col) in meta.columns.iter().enumerate() {
                        let ty = meta.col_types.get(idx).copied().unwrap_or(SqlType::Text);
                        let nullable = if meta.not_null_cols.contains(col) {
                            "NO"
                        } else {
                            "YES"
                        };
                        rows.push(vec![
                            SqlVal::Text(self.db_name.to_string()),
                            SqlVal::Text("public".into()),
                            SqlVal::Text(tname.clone()),
                            SqlVal::Text(col.clone()),
                            SqlVal::Int((idx + 1) as i64),
                            SqlVal::Text(nullable.into()),
                            SqlVal::Text(ty.pg_type_name().into()),
                        ]);
                    }
                }
                Some(Relation { schema, rows })
            }
            (Some("pg_catalog") | None, "pg_tables") => {
                let schema = vec![
                    (q.clone(), "schemaname".into()),
                    (q.clone(), "tablename".into()),
                    (q.clone(), "tableowner".into()),
                ];
                let rows = self
                    .catalog
                    .tables
                    .keys()
                    .map(|name| {
                        vec![
                            SqlVal::Text("public".into()),
                            SqlVal::Text(name.clone()),
                            SqlVal::Text("postgres".into()),
                        ]
                    })
                    .collect();
                Some(Relation { schema, rows })
            }
            (Some("pg_catalog") | None, "pg_namespace") => {
                let schema = vec![(q.clone(), "oid".into()), (q.clone(), "nspname".into())];
                let rows = vec![
                    vec![SqlVal::Int(11), SqlVal::Text("pg_catalog".into())],
                    vec![SqlVal::Int(2200), SqlVal::Text("public".into())],
                ];
                Some(Relation { schema, rows })
            }
            (Some("pg_catalog") | None, "pg_class") => {
                let schema = vec![
                    (q.clone(), "oid".into()),
                    (q.clone(), "relname".into()),
                    (q.clone(), "relnamespace".into()),
                    (q.clone(), "relkind".into()),
                ];
                let mut rows = Vec::new();
                for (name, meta) in &self.catalog.tables {
                    rows.push(vec![
                        SqlVal::Int(16384 + i64::from(meta.rel_id)),
                        SqlVal::Text(name.clone()),
                        SqlVal::Int(2200),
                        SqlVal::Text("r".into()),
                    ]);
                }
                for (i, name) in self.catalog.views.keys().enumerate() {
                    rows.push(vec![
                        SqlVal::Int(32768 + i as i64),
                        SqlVal::Text(name.clone()),
                        SqlVal::Int(2200),
                        SqlVal::Text("v".into()),
                    ]);
                }
                Some(Relation { schema, rows })
            }
            (Some("pg_catalog") | None, "pg_type") => {
                let schema = vec![(q.clone(), "oid".into()), (q.clone(), "typname".into())];
                let rows = vec![
                    vec![SqlVal::Int(16), SqlVal::Text("bool".into())],
                    vec![SqlVal::Int(20), SqlVal::Text("int8".into())],
                    vec![SqlVal::Int(23), SqlVal::Text("int4".into())],
                    vec![SqlVal::Int(25), SqlVal::Text("text".into())],
                    vec![SqlVal::Int(701), SqlVal::Text("float8".into())],
                ];
                Some(Relation { schema, rows })
            }
            (Some("pg_catalog") | None, "pg_attribute") => {
                let schema = vec![
                    (q.clone(), "attrelid".into()),
                    (q.clone(), "attname".into()),
                    (q.clone(), "atttypid".into()),
                    (q.clone(), "attnum".into()),
                    (q.clone(), "attnotnull".into()),
                    (q.clone(), "attisdropped".into()),
                ];
                let mut rows = Vec::new();
                for meta in self.catalog.tables.values() {
                    let rel_oid = 16384 + i64::from(meta.rel_id);
                    for (idx, col) in meta.columns.iter().enumerate() {
                        let ty = meta.col_types.get(idx).copied().unwrap_or(SqlType::Text);
                        rows.push(vec![
                            SqlVal::Int(rel_oid),
                            SqlVal::Text(col.clone()),
                            SqlVal::Int(i64::from(ty.pg_oid())),
                            SqlVal::Int((idx + 1) as i64),
                            SqlVal::Bool(meta.not_null_cols.contains(col)),
                            SqlVal::Bool(false),
                        ]);
                    }
                }
                Some(Relation { schema, rows })
            }
            _ => None,
        }
    }
}

/// Extract Mini-Neon's `AT LSN <n>` time-travel extension outside string literals before parsing
/// with `sqlparser`'s `PostgreSqlDialect`.
pub fn extract_at_lsn(raw_sql: &str) -> Result<(String, Option<Lsn>), SqlError> {
    let bytes = raw_sql.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if in_line_comment {
            if b == b'\n' {
                in_line_comment = false;
            }
            i += 1;
            continue;
        }
        if !in_single && !in_double && b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            in_line_comment = true;
            i += 2;
            continue;
        }
        if b == b'\'' && !in_double {
            in_single = !in_single;
            i += 1;
            continue;
        }
        if b == b'"' && !in_single {
            in_double = !in_double;
            i += 1;
            continue;
        }
        if !in_single && !in_double && i + 6 <= bytes.len() {
            let left_ok = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
            if left_ok && bytes[i..i + 6].eq_ignore_ascii_case(b"AT LSN") {
                let after_kw = i + 6;
                if after_kw < bytes.len() && bytes[after_kw].is_ascii_whitespace() {
                    let mut j = after_kw;
                    while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    let num_start = j;
                    while j < bytes.len() && bytes[j].is_ascii_digit() {
                        j += 1;
                    }
                    if j > num_start {
                        let lsn = raw_sql[num_start..j]
                            .parse::<Lsn>()
                            .map_err(|_| SqlError::syntax("invalid AT LSN value"))?;
                        let cleaned = format!("{} {}", &raw_sql[..i], &raw_sql[j..]);
                        return Ok((cleaned, Some(lsn)));
                    }
                    return Err(SqlError::syntax("invalid AT LSN value"));
                }
            }
        }
        i += 1;
    }
    Ok((raw_sql.to_string(), None))
}

/// Parse one or more PostgreSQL statements using `sqlparser::dialect::PostgreSqlDialect`.
pub fn parse_pg_sql(sql: &str) -> Result<Vec<Statement>, SqlError> {
    Parser::parse_sql(&PostgreSqlDialect {}, sql).map_err(|e| SqlError::syntax(e.to_string()))
}

pub fn obj_name_last(name: &ObjectName) -> String {
    name.0
        .last()
        .map(|p| p.to_string().trim_matches('"').to_ascii_lowercase())
        .unwrap_or_default()
}

pub fn ident_lower(id: &Ident) -> String {
    id.value.to_ascii_lowercase()
}

/// Evaluate CTEs (`WITH ...`) into a cloned `QueryContext` (used by `SELECT` and `WITH ... UPDATE`).
pub fn eval_with_ctes<'a>(
    ctx: &QueryContext<'a>,
    with: &ast::With,
) -> Result<QueryContext<'a>, SqlError> {
    let mut cur = QueryContext {
        db_name: ctx.db_name,
        branch_name: ctx.branch_name,
        lsn: ctx.lsn,
        catalog: ctx.catalog,
        table_rows: ctx.table_rows.clone(),
        alias_rows: ctx.alias_rows.clone(),
        ctes: ctx.ctes.clone(),
    };
    for cte in &with.cte_tables {
        let mut rel = eval_query(&cur, &cte.query)?;
        if !cte.alias.columns.is_empty() {
            for (i, col_def) in cte.alias.columns.iter().enumerate() {
                if let Some(slot) = rel.schema.get_mut(i) {
                    slot.1 = ident_lower(&col_def.name);
                }
            }
        }
        let cte_name = ident_lower(&cte.alias.name);
        cur = cur.with_cte(cte_name, rel);
    }
    Ok(cur)
}

/// Evaluate a full PostgreSQL `Query` (CTEs, SELECT, Joins, GROUP BY, HAVING, SetOps, ORDER BY, LIMIT/OFFSET).
pub fn eval_query(ctx: &QueryContext<'_>, query: &Query) -> Result<Relation, SqlError> {
    eval_query_with_outer(ctx, query, None)
}

fn eval_query_with_outer(
    ctx: &QueryContext<'_>,
    query: &Query,
    outer: Option<&RowScope<'_>>,
) -> Result<Relation, SqlError> {
    let mut owned_ctx: Option<QueryContext<'_>> = None;
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            let cur_ctx = owned_ctx.as_ref().unwrap_or(ctx);
            let mut rel = eval_query_with_outer(cur_ctx, &cte.query, outer)?;
            if !cte.alias.columns.is_empty() {
                for (i, col_def) in cte.alias.columns.iter().enumerate() {
                    if let Some(slot) = rel.schema.get_mut(i) {
                        slot.1 = ident_lower(&col_def.name);
                    }
                }
            }
            let cte_name = ident_lower(&cte.alias.name);
            owned_ctx = Some(cur_ctx.with_cte(cte_name, rel));
        }
    }
    let eff_ctx = owned_ctx.as_ref().unwrap_or(ctx);
    let order_exprs: &[OrderByExpr] = match &query.order_by {
        Some(ob) => match &ob.kind {
            ast::OrderByKind::Expressions(es) => es.as_slice(),
            ast::OrderByKind::All(_) => &[],
        },
        None => &[],
    };

    let mut rel = match query.body.as_ref() {
        SetExpr::Select(sel) => eval_select(eff_ctx, sel, outer, order_exprs)?,
        other => {
            let mut r = eval_set_expr(eff_ctx, other, outer)?;
            if !order_exprs.is_empty() {
                sort_relation_by_output(&mut r, eff_ctx, order_exprs, outer)?;
            }
            r
        }
    };

    // OFFSET & LIMIT.
    let (limit_expr, offset_expr) = match &query.limit_clause {
        Some(ast::LimitClause::LimitOffset { limit, offset, .. }) => {
            (limit.as_ref(), offset.as_ref().map(|o| &o.value))
        }
        Some(ast::LimitClause::OffsetCommaLimit { offset, limit }) => (Some(limit), Some(offset)),
        None => (None, None),
    };
    let empty_scope = RowScope::empty(outer);
    if let Some(off_e) = offset_expr {
        let off = eval_expr(eff_ctx, off_e, &empty_scope)?
            .as_i64()
            .unwrap_or(0)
            .max(0) as usize;
        if off >= rel.rows.len() {
            rel.rows.clear();
        } else {
            rel.rows.drain(0..off);
        }
    }
    if let Some(lim_e) = limit_expr {
        let lim = eval_expr(eff_ctx, lim_e, &empty_scope)?
            .as_i64()
            .unwrap_or(0)
            .max(0) as usize;
        rel.rows.truncate(lim);
    }

    Ok(rel)
}

fn cmp_order_val(a: &SqlVal, b: &SqlVal, desc: bool, nulls_first: bool) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let ord = a.cmp_total(b);
            if desc { ord.reverse() } else { ord }
        }
    }
}

fn sort_relation_by_output(
    rel: &mut Relation,
    ctx: &QueryContext<'_>,
    exprs: &[OrderByExpr],
    outer: Option<&RowScope<'_>>,
) -> Result<(), SqlError> {
    if exprs.is_empty() {
        return Ok(());
    }
    let mut keyed: Vec<(Vec<SqlVal>, Vec<SqlVal>)> = Vec::with_capacity(rel.rows.len());
    for row in &rel.rows {
        let scope = RowScope::new(&rel.schema, row, outer);
        let mut keys = Vec::with_capacity(exprs.len());
        for ob in exprs {
            let val = if let Expr::Value(v) = &ob.expr
                && let Value::Number(s, _) = &v.value
                && let Ok(pos) = s.parse::<usize>()
                && pos >= 1
                && pos <= row.len()
            {
                row[pos - 1].clone()
            } else {
                eval_expr(ctx, &ob.expr, &scope)?
            };
            keys.push(val);
        }
        keyed.push((keys, row.clone()));
    }
    sort_keyed_rows(&mut keyed, exprs);
    rel.rows = keyed.into_iter().map(|(_, r)| r).collect();
    Ok(())
}

fn sort_keyed_rows(keyed: &mut [(Vec<SqlVal>, Vec<SqlVal>)], exprs: &[OrderByExpr]) {
    keyed.sort_by(|(ka, _), (kb, _)| {
        for (i, ob) in exprs.iter().enumerate() {
            let desc = matches!(ob.options.sort, Some(ast::OrderBySort::Desc));
            // PostgreSQL default: ASC -> NULLS LAST, DESC -> NULLS FIRST.
            let nulls_first = ob.options.nulls_first.unwrap_or(desc);
            let ord = cmp_order_val(&ka[i], &kb[i], desc, nulls_first);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    });
}

fn eval_set_expr(
    ctx: &QueryContext<'_>,
    body: &SetExpr,
    outer: Option<&RowScope<'_>>,
) -> Result<Relation, SqlError> {
    match body {
        SetExpr::Select(sel) => eval_select(ctx, sel, outer, &[]),
        SetExpr::Query(q) => eval_query_with_outer(ctx, q, outer),
        SetExpr::Values(vals) => {
            let empty_scope = RowScope::empty(outer);
            let mut rows = Vec::with_capacity(vals.rows.len());
            let mut ncols = 0usize;
            for r in &vals.rows {
                let mut row = Vec::with_capacity(r.content.len());
                for e in &r.content {
                    row.push(eval_expr(ctx, e, &empty_scope)?);
                }
                ncols = ncols.max(row.len());
                rows.push(row);
            }
            let schema = (1..=ncols).map(|i| (None, format!("column{i}"))).collect();
            Ok(Relation { schema, rows })
        }
        SetExpr::SetOperation {
            op,
            set_quantifier,
            left,
            right,
        } => {
            let lrel = eval_set_expr(ctx, left, outer)?;
            let rrel = eval_set_expr(ctx, right, outer)?;
            if !lrel.schema.is_empty()
                && !rrel.schema.is_empty()
                && lrel.schema.len() != rrel.schema.len()
            {
                return Err(SqlError::syntax(
                    "each UNION/INTERSECT/EXCEPT query must have the same number of columns",
                ));
            }
            let all = matches!(
                set_quantifier,
                SetQuantifier::All | SetQuantifier::AllByName
            );
            let rows = match op {
                SetOperator::Union => {
                    let mut out = lrel.rows;
                    out.extend(rrel.rows);
                    if !all {
                        dedup_rows(&mut out);
                    }
                    out
                }
                SetOperator::Intersect => {
                    let mut right_counts: BTreeMap<Vec<SqlVal>, usize> = BTreeMap::new();
                    for r in rrel.rows {
                        *right_counts.entry(r).or_insert(0) += 1;
                    }
                    let mut out = Vec::new();
                    for r in lrel.rows {
                        if let Some(c) = right_counts.get_mut(&r)
                            && *c > 0
                        {
                            *c -= 1;
                            out.push(r);
                        }
                    }
                    if !all {
                        dedup_rows(&mut out);
                    }
                    out
                }
                SetOperator::Except => {
                    if all {
                        let mut right_counts: BTreeMap<Vec<SqlVal>, usize> = BTreeMap::new();
                        for r in rrel.rows {
                            *right_counts.entry(r).or_insert(0) += 1;
                        }
                        let mut out = Vec::new();
                        for r in lrel.rows {
                            if let Some(c) = right_counts.get_mut(&r)
                                && *c > 0
                            {
                                *c -= 1;
                                continue;
                            }
                            out.push(r);
                        }
                        out
                    } else {
                        let right_set: BTreeSet<Vec<SqlVal>> = rrel.rows.into_iter().collect();
                        let mut out: Vec<Vec<SqlVal>> = lrel
                            .rows
                            .into_iter()
                            .filter(|r| !right_set.contains(r))
                            .collect();
                        dedup_rows(&mut out);
                        out
                    }
                }
                other => {
                    return Err(SqlError::feature_not_supported(format!(
                        "unsupported set operator: {other:?}"
                    )));
                }
            };
            Ok(Relation {
                schema: lrel.schema,
                rows,
            })
        }
        other => Err(SqlError::feature_not_supported(format!(
            "unsupported query body: {other:?}"
        ))),
    }
}

fn dedup_rows(rows: &mut Vec<Vec<SqlVal>>) {
    let mut seen: BTreeSet<Vec<SqlVal>> = BTreeSet::new();
    rows.retain(|r| seen.insert(r.clone()));
}

fn eval_select(
    ctx: &QueryContext<'_>,
    sel: &Select,
    outer: Option<&RowScope<'_>>,
    order_exprs: &[OrderByExpr],
) -> Result<Relation, SqlError> {
    // Split top-level WHERE conjuncts so single-relation filters can be pushed down BEFORE
    // joins and comma-join equi-predicates (`FROM a, b, c WHERE a.id = b.a_id`) execute as
    // O(N + M) hash joins instead of materializing Cartesian products!
    let mut where_conjuncts: Vec<&Expr> = Vec::new();
    if let Some(selection) = &sel.selection {
        split_and_conjuncts(selection, &mut where_conjuncts);
    }
    let mut used_where = vec![false; where_conjuncts.len()];

    // 1. Evaluate FROM + JOINs with single-table predicate pushdown & connected comma-join order.
    let mut base = if sel.from.is_empty() {
        Relation {
            schema: Vec::new(),
            rows: vec![Vec::new()],
        }
    } else if sel.from.len() == 1 {
        eval_table_with_joins(ctx, &sel.from[0], outer)?
    } else {
        let mut rels: Vec<Relation> = Vec::with_capacity(sel.from.len());
        for twj in &sel.from {
            rels.push(eval_table_with_joins(ctx, twj, outer)?);
        }

        // Push single-relation WHERE predicates down onto each FROM item before joining!
        if !where_conjuncts.is_empty() {
            let schemas: Vec<Vec<(Option<String>, String)>> =
                rels.iter().map(|r| r.schema.clone()).collect();
            for (ri, rel) in rels.iter_mut().enumerate() {
                let mut local_preds: Vec<&Expr> = Vec::new();
                for (ci, &pred) in where_conjuncts.iter().enumerate() {
                    if used_where[ci] {
                        continue;
                    }
                    let others_conflict = schemas
                        .iter()
                        .enumerate()
                        .any(|(oi, os)| oi != ri && expr_ambiguous_with_schema(pred, os));
                    if !others_conflict && expr_bound_exclusively_to_schema(pred, &schemas[ri]) {
                        local_preds.push(pred);
                        used_where[ci] = true;
                    }
                }
                if !local_preds.is_empty() {
                    filter_relation_by_conjuncts(ctx, rel, &local_preds, outer)?;
                }
            }
        }

        // Greedy connected join ordering: start from the smallest filtered relation, then at each
        // step prefer an unjoined relation connected by an unused WHERE predicate (smallest first),
        // executing via Hash Join when an equi-predicate exists! Track join order so we restore
        // exact SQL `FROM` column order for `SELECT *` if relations were reordered.
        let orig_col_counts: Vec<usize> = rels.iter().map(|r| r.schema.len()).collect();
        let start_idx = rels
            .iter()
            .enumerate()
            .min_by_key(|(_, r)| r.rows.len())
            .map_or(0, |(i, _)| i);
        let mut remaining: Vec<Option<Relation>> = rels.into_iter().map(Some).collect();
        let mut join_order: Vec<usize> = Vec::with_capacity(remaining.len());
        let mut acc = remaining[start_idx].take().unwrap();
        join_order.push(start_idx);
        let mut left_count = remaining.len() - 1;

        while left_count > 0 {
            let mut best_pick: Option<(usize, Vec<usize>, bool, usize)> = None;
            for (idx, cand_opt) in remaining.iter().enumerate() {
                let Some(cand) = cand_opt else { continue };
                let mut connecting: Vec<usize> = Vec::new();
                let mut has_equi = false;
                for (ci, &pred) in where_conjuncts.iter().enumerate() {
                    if used_where[ci] {
                        continue;
                    }
                    if expr_bound_to_pair(pred, &acc.schema, &cand.schema) {
                        if extract_equi_pair(pred, &acc.schema, &cand.schema).is_some() {
                            has_equi = true;
                        }
                        connecting.push(ci);
                    }
                }
                let score_better = match &best_pick {
                    None => true,
                    Some((_, best_c, best_eq, best_rows)) => {
                        let cur_conn = !connecting.is_empty();
                        let best_conn = !best_c.is_empty();
                        (has_equi, cur_conn, std::cmp::Reverse(cand.rows.len()))
                            > (*best_eq, best_conn, std::cmp::Reverse(*best_rows))
                    }
                };
                if score_better {
                    best_pick = Some((idx, connecting, has_equi, cand.rows.len()));
                }
            }
            let (pick_idx, conn_idxs, _, _) = best_pick.unwrap();
            let rhs = remaining[pick_idx].take().unwrap();
            join_order.push(pick_idx);
            left_count -= 1;
            if conn_idxs.is_empty() {
                acc = cross_join(acc, rhs);
            } else {
                let preds: Vec<&Expr> = conn_idxs.iter().map(|&ci| where_conjuncts[ci]).collect();
                for ci in conn_idxs {
                    used_where[ci] = true;
                }
                acc =
                    eval_join_with_conjuncts(ctx, acc, rhs, JoinKind::Inner, &preds, None, outer)?;
            }
        }
        // Restore original `FROM` clause column order if greedy join ordering reordered tables.
        let is_identity = join_order.iter().enumerate().all(|(i, &o)| i == o);
        if !is_identity {
            let mut joined_offsets = vec![0usize; orig_col_counts.len()];
            let mut off = 0usize;
            for &orig_i in &join_order {
                joined_offsets[orig_i] = off;
                off += orig_col_counts[orig_i];
            }
            let mut perm: Vec<usize> = Vec::with_capacity(acc.schema.len());
            for (orig_i, &cnt) in orig_col_counts.iter().enumerate() {
                let base_off = joined_offsets[orig_i];
                for k in 0..cnt {
                    perm.push(base_off + k);
                }
            }
            let new_schema = perm.iter().map(|&p| acc.schema[p].clone()).collect();
            let new_rows = acc
                .rows
                .into_iter()
                .map(|r| perm.iter().map(|&p| r[p].clone()).collect())
                .collect();
            acc = Relation {
                schema: new_schema,
                rows: new_rows,
            };
        }
        acc
    };

    // 2. Remaining WHERE conjuncts (full predicate for single-table queries, or residual cross-table/subquery predicates).
    let rem_preds: Vec<&Expr> = where_conjuncts
        .iter()
        .enumerate()
        .filter(|(i, _)| !used_where[*i])
        .map(|(_, &e)| e)
        .collect();
    if !rem_preds.is_empty() {
        filter_relation_by_conjuncts(ctx, &mut base, &rem_preds, outer)?;
    }

    // 3. Detect GROUP BY / Aggregates.
    let group_exprs: Vec<Expr> = match &sel.group_by {
        GroupByExpr::Expressions(es, _) => es.clone(),
        GroupByExpr::All(_) => Vec::new(),
    };
    let has_aggs = !group_exprs.is_empty()
        || sel.having.is_some()
        || sel.projection.iter().any(select_item_has_agg)
        || order_exprs.iter().any(|ob| expr_has_agg(&ob.expr));

    let mut out = if has_aggs {
        eval_grouped_select(ctx, sel, &base, &group_exprs, outer, order_exprs)?
    } else {
        eval_projected_select(ctx, sel, &base, outer, order_exprs)?
    };

    // 4. DISTINCT (if present, deduplicate and re-sort by output if ORDER BY was requested).
    if sel.distinct.is_some() {
        dedup_rows(&mut out.rows);
        if !order_exprs.is_empty() {
            let _ = sort_relation_by_output(&mut out, ctx, order_exprs, outer);
        }
    }

    Ok(out)
}

fn eval_table_with_joins(
    ctx: &QueryContext<'_>,
    twj: &ast::TableWithJoins,
    outer: Option<&RowScope<'_>>,
) -> Result<Relation, SqlError> {
    let mut left = eval_table_factor(ctx, &twj.relation, outer)?;
    for join in &twj.joins {
        let right = eval_table_factor(ctx, &join.relation, outer)?;
        left = eval_join(ctx, left, right, &join.join_operator, outer)?;
    }
    Ok(left)
}

fn eval_table_factor(
    ctx: &QueryContext<'_>,
    tf: &TableFactor,
    outer: Option<&RowScope<'_>>,
) -> Result<Relation, SqlError> {
    match tf {
        TableFactor::Table {
            name, alias, args, ..
        } => {
            if let Some(targs) = args
                && obj_name_last(name) == "generate_series"
            {
                let empty_scope = RowScope::empty(outer);
                let arg_es: Vec<&Expr> = targs
                    .args
                    .iter()
                    .filter_map(|a| extract_func_arg_expr(a).ok())
                    .collect();
                let vals = eval_generate_series(ctx, &arg_es, &empty_scope)?;
                let qual = alias.as_ref().map(|a| ident_lower(&a.name));
                let cname = alias
                    .as_ref()
                    .and_then(|a| a.columns.first())
                    .map(|cd| ident_lower(&cd.name))
                    .or_else(|| qual.clone())
                    .unwrap_or_else(|| "generate_series".to_string());
                let rows = vals.into_iter().map(|v| vec![v]).collect();
                return Ok(Relation {
                    schema: vec![(qual, cname)],
                    rows,
                });
            }
            let alias_str = alias.as_ref().map(|a| ident_lower(&a.name));
            let mut rel = ctx.load_relation(name, alias_str.as_deref())?;
            if let Some(a) = alias
                && !a.columns.is_empty()
            {
                for (i, col_def) in a.columns.iter().enumerate() {
                    if let Some(slot) = rel.schema.get_mut(i) {
                        slot.1 = ident_lower(&col_def.name);
                    }
                }
            }
            Ok(rel)
        }
        TableFactor::Derived {
            subquery, alias, ..
        } => {
            let mut rel = eval_query_with_outer(ctx, subquery, outer)?;
            let qual = alias.as_ref().map(|a| ident_lower(&a.name));
            for (i, slot) in rel.schema.iter_mut().enumerate() {
                slot.0 = qual.clone();
                if let Some(a) = alias
                    && let Some(cd) = a.columns.get(i)
                {
                    slot.1 = ident_lower(&cd.name);
                }
            }
            Ok(rel)
        }
        TableFactor::UNNEST {
            alias,
            array_exprs,
            with_offset,
            with_offset_alias,
            ..
        } => {
            let empty_scope = RowScope::empty(outer);
            let mut cols_data: Vec<Vec<SqlVal>> = Vec::with_capacity(array_exprs.len());
            let mut max_len = 0usize;
            for ae in array_exprs {
                let v = eval_expr(ctx, ae, &empty_scope)?;
                let elems: Vec<SqlVal> = match v {
                    SqlVal::Array(es) => es,
                    SqlVal::Null => Vec::new(),
                    other => match other.to_pg_text() {
                        Some(s) => parse_pg_array_text(&s)
                            .into_iter()
                            .map(|e| {
                                if e == "NULL" {
                                    SqlVal::Null
                                } else {
                                    SqlVal::Text(e)
                                }
                            })
                            .collect(),
                        None => Vec::new(),
                    },
                };
                max_len = max_len.max(elems.len());
                cols_data.push(elems);
            }
            let qual = alias.as_ref().map(|a| ident_lower(&a.name));
            let mut schema = Vec::new();
            for i in 0..cols_data.len() {
                let cname = alias
                    .as_ref()
                    .and_then(|a| a.columns.get(i))
                    .map(|cd| ident_lower(&cd.name))
                    .or_else(|| {
                        if cols_data.len() == 1 {
                            qual.clone()
                        } else {
                            None
                        }
                    })
                    .unwrap_or_else(|| "unnest".to_string());
                schema.push((qual.clone(), cname));
            }
            if *with_offset {
                let off_col = with_offset_alias
                    .as_ref()
                    .map(ident_lower)
                    .unwrap_or_else(|| "ordinality".to_string());
                schema.push((qual.clone(), off_col));
            }
            let mut rows = Vec::with_capacity(max_len);
            for r in 0..max_len {
                let mut row = Vec::with_capacity(schema.len());
                for col in &cols_data {
                    row.push(col.get(r).cloned().unwrap_or(SqlVal::Null));
                }
                if *with_offset {
                    row.push(SqlVal::Int((r + 1) as i64));
                }
                rows.push(row);
            }
            Ok(Relation { schema, rows })
        }
        TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } => {
            let mut rel = eval_table_with_joins(ctx, table_with_joins, outer)?;
            if let Some(a) = alias {
                let q = Some(ident_lower(&a.name));
                for slot in &mut rel.schema {
                    slot.0 = q.clone();
                }
            }
            Ok(rel)
        }
        other => Err(SqlError::feature_not_supported(format!(
            "unsupported FROM clause: {other:?}"
        ))),
    }
}

fn cross_join(left: Relation, right: Relation) -> Relation {
    let mut schema = left.schema;
    schema.extend(right.schema);
    let mut rows = Vec::with_capacity(left.rows.len() * right.rows.len());
    for l in &left.rows {
        for r in &right.rows {
            let mut row = Vec::with_capacity(l.len() + r.len());
            row.extend(l.iter().cloned());
            row.extend(r.iter().cloned());
            rows.push(row);
        }
    }
    Relation { schema, rows }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
    Cross,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum JoinHashKey {
    Int(i64),
    FloatBits(u64),
    Bool(bool),
    Timestamptz(i64),
    Text(String),
}

fn sqlval_to_join_key(val: &SqlVal) -> Option<JoinHashKey> {
    match val {
        SqlVal::Null => None,
        SqlVal::Int(n) => Some(JoinHashKey::Int(*n)),
        SqlVal::Float(f) => {
            if f.is_nan() {
                None
            } else if f.fract() == 0.0 && *f >= (i64::MIN as f64) && *f <= (i64::MAX as f64) {
                Some(JoinHashKey::Int(*f as i64))
            } else if *f == 0.0 {
                Some(JoinHashKey::Int(0))
            } else {
                Some(JoinHashKey::FloatBits(f.to_bits()))
            }
        }
        SqlVal::Bool(b) => Some(JoinHashKey::Bool(*b)),
        SqlVal::Timestamptz(us) => Some(JoinHashKey::Timestamptz(*us)),
        SqlVal::Text(s) => Some(JoinHashKey::Text(s.clone())),
        other => other.to_pg_text().map(JoinHashKey::Text),
    }
}

pub fn split_and_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match expr {
        Expr::Nested(inner) => split_and_conjuncts(inner, out),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            split_and_conjuncts(left, out);
            split_and_conjuncts(right, out);
        }
        other => out.push(other),
    }
}

fn expr_contains_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery(_) | Expr::Exists { .. } => true,
        Expr::In { expr, target, .. } => {
            expr_contains_subquery(expr)
                || matches!(
                    target,
                    ast::InTarget::Subquery(_) | ast::InTarget::Table { .. }
                )
        }
        Expr::BinaryOp { left, right, .. }
        | Expr::AnyOp { left, right, .. }
        | Expr::IsDistinctFrom(left, right)
        | Expr::IsNotDistinctFrom(left, right) => {
            expr_contains_subquery(left) || expr_contains_subquery(right)
        }
        Expr::UnaryOp { expr, .. }
        | Expr::Nested(expr)
        | Expr::Cast { expr, .. }
        | Expr::Extract { expr, .. }
        | Expr::Floor { expr, .. }
        | Expr::Ceil { expr, .. }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsTrue(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotFalse(expr) => expr_contains_subquery(expr),
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_contains_subquery(expr)
                || expr_contains_subquery(low)
                || expr_contains_subquery(high)
        }
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            expr_contains_subquery(expr) || expr_contains_subquery(pattern)
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand.as_deref().is_some_and(expr_contains_subquery)
                || conditions.iter().any(|c| {
                    expr_contains_subquery(&c.condition) || expr_contains_subquery(&c.result)
                })
                || else_result.as_deref().is_some_and(expr_contains_subquery)
        }
        Expr::Function(f) => func_arg_exprs(&f.args)
            .into_iter()
            .any(expr_contains_subquery),
        Expr::CompoundFieldAccess { root, .. } => expr_contains_subquery(root),
        Expr::Array(arr) => arr.elem.iter().any(expr_contains_subquery),
        _ => false,
    }
}

pub fn collect_col_refs(expr: &Expr, out: &mut Vec<(Option<String>, String)>) {
    match expr {
        Expr::Identifier(id) => {
            let c = ident_lower(id);
            if !matches!(c.as_str(), "current_user" | "current_schema") {
                out.push((None, c));
            }
        }
        Expr::CompoundIdentifier(parts) => {
            if parts.len() >= 2 {
                let q = ident_lower(&parts[parts.len() - 2]);
                let c = ident_lower(&parts[parts.len() - 1]);
                out.push((Some(q), c));
            } else if let Some(p) = parts.first() {
                out.push((None, ident_lower(p)));
            }
        }
        Expr::BinaryOp { left, right, .. }
        | Expr::AnyOp { left, right, .. }
        | Expr::IsDistinctFrom(left, right)
        | Expr::IsNotDistinctFrom(left, right) => {
            collect_col_refs(left, out);
            collect_col_refs(right, out);
        }
        Expr::UnaryOp { expr, .. }
        | Expr::Nested(expr)
        | Expr::Cast { expr, .. }
        | Expr::Extract { expr, .. }
        | Expr::Floor { expr, .. }
        | Expr::Ceil { expr, .. }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsTrue(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotFalse(expr) => collect_col_refs(expr, out),
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_col_refs(expr, out);
            collect_col_refs(low, out);
            collect_col_refs(high, out);
        }
        Expr::In { expr, target, .. } => {
            collect_col_refs(expr, out);
            if let ast::InTarget::List(es) = target {
                for e in es {
                    collect_col_refs(e, out);
                }
            }
        }
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            collect_col_refs(expr, out);
            collect_col_refs(pattern, out);
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                collect_col_refs(o, out);
            }
            for c in conditions {
                collect_col_refs(&c.condition, out);
                collect_col_refs(&c.result, out);
            }
            if let Some(e) = else_result {
                collect_col_refs(e, out);
            }
        }
        Expr::Function(f) => {
            for a in func_arg_exprs(&f.args) {
                collect_col_refs(a, out);
            }
        }
        Expr::CompoundFieldAccess { root, .. } => collect_col_refs(root, out),
        Expr::Array(arr) => {
            for e in &arr.elem {
                collect_col_refs(e, out);
            }
        }
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            collect_col_refs(expr, out);
            if let Some(e) = substring_from {
                collect_col_refs(e, out);
            }
            if let Some(e) = substring_for {
                collect_col_refs(e, out);
            }
        }
        Expr::Trim {
            expr, trim_what, ..
        } => {
            collect_col_refs(expr, out);
            if let Some(e) = trim_what {
                collect_col_refs(e, out);
            }
        }
        Expr::Position { expr, r#in } => {
            collect_col_refs(expr, out);
            collect_col_refs(r#in, out);
        }
        _ => {}
    }
}

fn schema_matches_ref(schema: &[(Option<String>, String)], qual: Option<&str>, col: &str) -> bool {
    schema
        .iter()
        .any(|(q, c)| c == col && (qual.is_none() || q.as_deref() == qual))
}

fn expr_bound_exclusively_to_schema(expr: &Expr, schema: &[(Option<String>, String)]) -> bool {
    if expr_contains_subquery(expr) {
        return false;
    }
    let mut refs = Vec::new();
    collect_col_refs(expr, &mut refs);
    !refs.is_empty()
        && refs
            .iter()
            .all(|(q, c)| schema_matches_ref(schema, q.as_deref(), c))
}

fn expr_ambiguous_with_schema(expr: &Expr, other: &[(Option<String>, String)]) -> bool {
    let mut refs = Vec::new();
    collect_col_refs(expr, &mut refs);
    refs.iter()
        .any(|(q, c)| schema_matches_ref(other, q.as_deref(), c))
}

fn expr_bound_to_pair(
    expr: &Expr,
    left: &[(Option<String>, String)],
    right: &[(Option<String>, String)],
) -> bool {
    if expr_contains_subquery(expr) {
        return false;
    }
    let mut refs = Vec::new();
    collect_col_refs(expr, &mut refs);
    if refs.is_empty() {
        return false;
    }
    let mut touches_left = false;
    let mut touches_right = false;
    for (q, c) in &refs {
        let in_l = schema_matches_ref(left, q.as_deref(), c);
        let in_r = schema_matches_ref(right, q.as_deref(), c);
        if !in_l && !in_r {
            return false;
        }
        if in_l {
            touches_left = true;
        }
        if in_r {
            touches_right = true;
        }
    }
    touches_left && touches_right
}

fn extract_equi_pair<'a>(
    expr: &'a Expr,
    left: &[(Option<String>, String)],
    right: &[(Option<String>, String)],
) -> Option<(&'a Expr, &'a Expr)> {
    let inner = match expr {
        Expr::Nested(e) => e.as_ref(),
        other => other,
    };
    let Expr::BinaryOp {
        left: le,
        op: BinaryOperator::Eq,
        right: re,
    } = inner
    else {
        return None;
    };
    let l_only_left =
        expr_bound_exclusively_to_schema(le, left) && !expr_ambiguous_with_schema(le, right);
    let r_only_right =
        expr_bound_exclusively_to_schema(re, right) && !expr_ambiguous_with_schema(re, left);
    if l_only_left && r_only_right {
        return Some((le, re));
    }
    let l_only_right =
        expr_bound_exclusively_to_schema(le, right) && !expr_ambiguous_with_schema(le, left);
    let r_only_left =
        expr_bound_exclusively_to_schema(re, left) && !expr_ambiguous_with_schema(re, right);
    if l_only_right && r_only_left {
        return Some((re, le));
    }
    None
}

fn filter_relation_by_conjuncts(
    ctx: &QueryContext<'_>,
    rel: &mut Relation,
    preds: &[&Expr],
    outer: Option<&RowScope<'_>>,
) -> Result<(), SqlError> {
    let mut filtered = Vec::with_capacity(rel.rows.len());
    'row: for row in std::mem::take(&mut rel.rows) {
        let scope = RowScope::new(&rel.schema, &row, outer);
        for &p in preds {
            if eval_expr(ctx, p, &scope)?.as_bool() != Some(true) {
                continue 'row;
            }
        }
        filtered.push(row);
    }
    rel.rows = filtered;
    Ok(())
}

fn eval_join(
    ctx: &QueryContext<'_>,
    left: Relation,
    right: Relation,
    op: &JoinOperator,
    outer: Option<&RowScope<'_>>,
) -> Result<Relation, SqlError> {
    let (kind, constraint) = match op {
        JoinOperator::CrossJoin(_) => (JoinKind::Cross, &JoinConstraint::None),
        JoinOperator::Join(c) | JoinOperator::Inner(c) => (JoinKind::Inner, c),
        JoinOperator::Left(c) | JoinOperator::LeftOuter(c) => (JoinKind::Left, c),
        JoinOperator::Right(c) | JoinOperator::RightOuter(c) => (JoinKind::Right, c),
        JoinOperator::FullOuter(c) => (JoinKind::Full, c),
        other => {
            return Err(SqlError::feature_not_supported(format!(
                "unsupported JOIN operator: {other:?}"
            )));
        }
    };

    if matches!(kind, JoinKind::Cross) && matches!(constraint, JoinConstraint::None) {
        return Ok(cross_join(left, right));
    }

    // Resolve NATURAL / USING column pairs.
    let eq_pairs: Option<Vec<(usize, usize)>> = match constraint {
        JoinConstraint::Natural => {
            let mut pairs = Vec::new();
            for (li, (_, lc)) in left.schema.iter().enumerate() {
                if let Some(ri) = right.schema.iter().position(|(_, rc)| rc == lc) {
                    pairs.push((li, ri));
                }
            }
            Some(pairs)
        }
        JoinConstraint::Using(cols) => {
            let mut pairs = Vec::new();
            for c in cols {
                let cname = obj_name_last(c);
                let li = left
                    .schema
                    .iter()
                    .position(|(_, lc)| lc == &cname)
                    .ok_or_else(|| SqlError::undefined_column(&cname))?;
                let ri = right
                    .schema
                    .iter()
                    .position(|(_, rc)| rc == &cname)
                    .ok_or_else(|| SqlError::undefined_column(&cname))?;
                pairs.push((li, ri));
            }
            Some(pairs)
        }
        _ => None,
    };

    let mut on_conjuncts: Vec<&Expr> = Vec::new();
    if let JoinConstraint::On(on_expr) = constraint {
        split_and_conjuncts(on_expr, &mut on_conjuncts);
    }

    eval_join_with_conjuncts(ctx, left, right, kind, &on_conjuncts, eq_pairs, outer)
}

fn eval_join_with_conjuncts(
    ctx: &QueryContext<'_>,
    left: Relation,
    right: Relation,
    kind: JoinKind,
    on_conjuncts: &[&Expr],
    eq_pairs: Option<Vec<(usize, usize)>>,
    outer: Option<&RowScope<'_>>,
) -> Result<Relation, SqlError> {
    let l_len = left.schema.len();
    let r_len = right.schema.len();
    let mut combined_schema = left.schema.clone();
    combined_schema.extend(right.schema.clone());

    // Partition ON conjuncts into hashable equi-join key expressions + residual predicates.
    let mut equi_exprs: Vec<(&Expr, &Expr)> = Vec::new();
    let mut residual_preds: Vec<&Expr> = Vec::new();
    for &c in on_conjuncts {
        if let Some(pair) = extract_equi_pair(c, &left.schema, &right.schema) {
            equi_exprs.push(pair);
        } else {
            residual_preds.push(c);
        }
    }

    let can_hash_join = eq_pairs.as_ref().is_some_and(|p| !p.is_empty()) || !equi_exprs.is_empty();

    let mut rows = Vec::new();
    let mut right_matched = vec![false; right.rows.len()];

    // Check if hash keys have uniform type family across left & right (so Int vs Text cross-type
    // joins safely fall back to nested loop without risking missed coercions!).
    let mut use_hash = can_hash_join;
    let mut right_key_vals: Vec<Vec<SqlVal>> = Vec::new();
    let mut left_key_vals: Vec<Vec<SqlVal>> = Vec::new();
    if use_hash {
        if let Some(pairs) = &eq_pairs {
            right_key_vals = right
                .rows
                .iter()
                .map(|r| pairs.iter().map(|&(_, ri)| r[ri].clone()).collect())
                .collect();
            left_key_vals = left
                .rows
                .iter()
                .map(|l| pairs.iter().map(|&(li, _)| l[li].clone()).collect())
                .collect();
        } else {
            right_key_vals.reserve(right.rows.len());
            for rrow in &right.rows {
                let rscope = RowScope::new(&right.schema, rrow, outer);
                let mut kv = Vec::with_capacity(equi_exprs.len());
                for &(_, re) in &equi_exprs {
                    kv.push(eval_expr(ctx, re, &rscope)?);
                }
                right_key_vals.push(kv);
            }
            left_key_vals.reserve(left.rows.len());
            for lrow in &left.rows {
                let lscope = RowScope::new(&left.schema, lrow, outer);
                let mut kv = Vec::with_capacity(equi_exprs.len());
                for &(le, _) in &equi_exprs {
                    kv.push(eval_expr(ctx, le, &lscope)?);
                }
                left_key_vals.push(kv);
            }
        }
        // Verify type-family compatibility on each key position (if one side is Text and the other
        // is Int/Float/Bool/Timestamptz, fall back to nested loop for exact PG text coercion).
        let nkeys = eq_pairs.as_ref().map_or(equi_exprs.len(), Vec::len);
        for k in 0..nkeys {
            let l_sample = left_key_vals.iter().find_map(|v| {
                let x = &v[k];
                if x.is_null() {
                    None
                } else {
                    sqlval_to_join_key(x)
                }
            });
            let r_sample = right_key_vals.iter().find_map(|v| {
                let x = &v[k];
                if x.is_null() {
                    None
                } else {
                    sqlval_to_join_key(x)
                }
            });
            if let (Some(lk), Some(rk)) = (l_sample, r_sample) {
                let same_family = matches!(
                    (lk, rk),
                    (
                        JoinHashKey::Int(_) | JoinHashKey::FloatBits(_),
                        JoinHashKey::Int(_) | JoinHashKey::FloatBits(_)
                    ) | (JoinHashKey::Bool(_), JoinHashKey::Bool(_))
                        | (JoinHashKey::Timestamptz(_), JoinHashKey::Timestamptz(_))
                        | (JoinHashKey::Text(_), JoinHashKey::Text(_))
                );
                if !same_family {
                    use_hash = false;
                    break;
                }
            }
        }
    }

    if use_hash {
        // O(N + M) Hash Join: build hash table on right side, probe from left side!
        let mut build_map: HashMap<Vec<JoinHashKey>, Vec<usize>> =
            HashMap::with_capacity(right.rows.len());
        for (ridx, rkv) in right_key_vals.iter().enumerate() {
            let key_opt: Option<Vec<JoinHashKey>> = rkv.iter().map(sqlval_to_join_key).collect();
            if let Some(key) = key_opt {
                build_map.entry(key).or_default().push(ridx);
            }
        }
        for (lidx, lrow) in left.rows.iter().enumerate() {
            let mut any_match = false;
            let key_opt: Option<Vec<JoinHashKey>> =
                left_key_vals[lidx].iter().map(sqlval_to_join_key).collect();
            if let Some(key) = key_opt
                && let Some(bucket) = build_map.get(&key)
            {
                for &ridx in bucket {
                    let rrow = &right.rows[ridx];
                    // Exact 3-valued confirmation + residual non-equi predicates.
                    let eq_ok = left_key_vals[lidx]
                        .iter()
                        .zip(right_key_vals[ridx].iter())
                        .all(|(lv, rv)| lv.cmp_3val(rv) == Some(Ordering::Equal));
                    if !eq_ok {
                        continue;
                    }
                    let mut combined = Vec::with_capacity(l_len + r_len);
                    combined.extend(lrow.iter().cloned());
                    combined.extend(rrow.iter().cloned());
                    if !residual_preds.is_empty() {
                        let scope = RowScope::new(&combined_schema, &combined, outer);
                        let mut ok = true;
                        for &rp in &residual_preds {
                            if eval_expr(ctx, rp, &scope)?.as_bool() != Some(true) {
                                ok = false;
                                break;
                            }
                        }
                        if !ok {
                            continue;
                        }
                    }
                    any_match = true;
                    right_matched[ridx] = true;
                    rows.push(combined);
                }
            }
            if !any_match && matches!(kind, JoinKind::Left | JoinKind::Full) {
                let mut combined = Vec::with_capacity(l_len + r_len);
                combined.extend(lrow.iter().cloned());
                combined.extend(std::iter::repeat_n(SqlVal::Null, r_len));
                rows.push(combined);
            }
        }
    } else {
        // Nested-loop fallback for non-equi joins (e.g. `ON a.x < b.y`, `OR`, cross-type coercions).
        for lrow in &left.rows {
            let mut any_match = false;
            for (ridx, rrow) in right.rows.iter().enumerate() {
                let matched = if let Some(pairs) = &eq_pairs {
                    pairs
                        .iter()
                        .all(|&(li, ri)| lrow[li].cmp_3val(&rrow[ri]) == Some(Ordering::Equal))
                } else if !on_conjuncts.is_empty() {
                    let mut combined = Vec::with_capacity(l_len + r_len);
                    combined.extend(lrow.iter().cloned());
                    combined.extend(rrow.iter().cloned());
                    let scope = RowScope::new(&combined_schema, &combined, outer);
                    let mut ok = true;
                    for &c in on_conjuncts {
                        if eval_expr(ctx, c, &scope)?.as_bool() != Some(true) {
                            ok = false;
                            break;
                        }
                    }
                    ok
                } else {
                    true
                };
                if matched {
                    any_match = true;
                    right_matched[ridx] = true;
                    let mut combined = Vec::with_capacity(l_len + r_len);
                    combined.extend(lrow.iter().cloned());
                    combined.extend(rrow.iter().cloned());
                    rows.push(combined);
                }
            }
            if !any_match && matches!(kind, JoinKind::Left | JoinKind::Full) {
                let mut combined = Vec::with_capacity(l_len + r_len);
                combined.extend(lrow.iter().cloned());
                combined.extend(std::iter::repeat_n(SqlVal::Null, r_len));
                rows.push(combined);
            }
        }
    }

    if matches!(kind, JoinKind::Right | JoinKind::Full) {
        for (ridx, rrow) in right.rows.iter().enumerate() {
            if !right_matched[ridx] {
                let mut combined = Vec::with_capacity(l_len + r_len);
                combined.extend(std::iter::repeat_n(SqlVal::Null, l_len));
                combined.extend(rrow.iter().cloned());
                rows.push(combined);
            }
        }
    }

    // For NATURAL / USING joins, coalesce the duplicate right-side join columns out of output.
    if let Some(pairs) = eq_pairs {
        let drop_right: BTreeSet<usize> = pairs.iter().map(|&(_, ri)| l_len + ri).collect();
        let coalesce_map: BTreeMap<usize, usize> =
            pairs.iter().map(|&(li, ri)| (li, l_len + ri)).collect();
        let final_schema: Vec<(Option<String>, String)> = combined_schema
            .into_iter()
            .enumerate()
            .filter(|(i, _)| !drop_right.contains(i))
            .map(|(_, s)| s)
            .collect();
        let final_rows: Vec<Vec<SqlVal>> = rows
            .into_iter()
            .map(|r| {
                r.iter()
                    .enumerate()
                    .filter(|(i, _)| !drop_right.contains(i))
                    .map(|(i, v)| {
                        if v.is_null()
                            && let Some(&ri) = coalesce_map.get(&i)
                        {
                            r[ri].clone()
                        } else {
                            v.clone()
                        }
                    })
                    .collect()
            })
            .collect();
        return Ok(Relation {
            schema: final_schema,
            rows: final_rows,
        });
    }

    Ok(Relation {
        schema: combined_schema,
        rows,
    })
}

fn eval_projected_select(
    ctx: &QueryContext<'_>,
    sel: &Select,
    base: &Relation,
    outer: Option<&RowScope<'_>>,
    order_exprs: &[OrderByExpr],
) -> Result<Relation, SqlError> {
    let mut out_schema: Vec<(Option<String>, String)> = Vec::new();
    let mut expanded_items: Vec<(String, ProjItem<'_>)> = Vec::new();

    for item in &sel.projection {
        match item {
            SelectItem::Wildcard(_) => {
                for (idx, (q, c)) in base.schema.iter().enumerate() {
                    out_schema.push((q.clone(), c.clone()));
                    expanded_items.push((c.clone(), ProjItem::ColIdx(idx)));
                }
            }
            SelectItem::QualifiedWildcard(kind, _) => {
                let target = match kind {
                    ast::SelectItemQualifiedWildcardKind::ObjectName(n) => obj_name_last(n),
                    ast::SelectItemQualifiedWildcardKind::Expr(e) => {
                        e.to_string().trim_matches('"').to_ascii_lowercase()
                    }
                };
                let mut found = false;
                for (idx, (q, c)) in base.schema.iter().enumerate() {
                    if q.as_deref() == Some(target.as_str()) {
                        found = true;
                        out_schema.push((q.clone(), c.clone()));
                        expanded_items.push((c.clone(), ProjItem::ColIdx(idx)));
                    }
                }
                if !found {
                    return Err(SqlError::undefined_table(&target));
                }
            }
            SelectItem::UnnamedExpr(e) => {
                let cname = default_expr_name(e);
                out_schema.push((None, cname.clone()));
                expanded_items.push((cname, ProjItem::Expr(e)));
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let cname = ident_lower(alias);
                out_schema.push((None, cname.clone()));
                expanded_items.push((cname, ProjItem::Expr(expr)));
            }
            SelectItem::ExprWithAliases { expr, aliases } => {
                let cname = aliases
                    .first()
                    .map(ident_lower)
                    .unwrap_or_else(|| default_expr_name(expr));
                out_schema.push((None, cname.clone()));
                expanded_items.push((cname, ProjItem::Expr(expr)));
            }
        }
    }

    // Pre-compute window functions (`row_number() OVER (...)`, `count() OVER (...)`, `sum() OVER (...)`, `lag() OVER (...)`)
    // if any projection expression contains an `OVER` clause!
    let has_window = expanded_items
        .iter()
        .any(|(_, it)| matches!(it, ProjItem::Expr(e) if expr_has_window(e)));
    let window_vals: Vec<BTreeMap<String, SqlVal>> = if has_window {
        compute_window_values(ctx, base, &expanded_items, outer)?
    } else {
        Vec::new()
    };

    let has_srf = expanded_items.iter().any(|(_, it)| {
        matches!(it, ProjItem::Expr(Expr::Function(f)) if obj_name_last(&f.name) == "generate_series")
    });

    let mut keyed: Vec<(Vec<SqlVal>, Vec<SqlVal>)> = Vec::with_capacity(base.rows.len());
    for (ridx, row) in base.rows.iter().enumerate() {
        let base_scope = RowScope::with_overrides(&base.schema, row, outer, window_vals.get(ridx));
        let out_rows_for_input: Vec<Vec<SqlVal>> = if has_srf {
            let mut cols_expanded: Vec<Vec<SqlVal>> = Vec::with_capacity(expanded_items.len());
            let mut max_srf = 0usize;
            for (_, item) in &expanded_items {
                match item {
                    ProjItem::Expr(Expr::Function(f))
                        if obj_name_last(&f.name) == "generate_series" =>
                    {
                        let arg_es = func_arg_exprs(&f.args);
                        let series = eval_generate_series(ctx, &arg_es, &base_scope)?;
                        max_srf = max_srf.max(series.len());
                        cols_expanded.push(series);
                    }
                    ProjItem::ColIdx(i) => cols_expanded.push(vec![row[*i].clone()]),
                    ProjItem::Expr(e) => cols_expanded.push(vec![eval_expr(ctx, e, &base_scope)?]),
                }
            }
            let mut produced = Vec::with_capacity(max_srf);
            for k in 0..max_srf {
                let mut r = Vec::with_capacity(expanded_items.len());
                for (ci, (_, item)) in expanded_items.iter().enumerate() {
                    let is_srf = matches!(
                        item,
                        ProjItem::Expr(Expr::Function(f)) if obj_name_last(&f.name) == "generate_series"
                    );
                    let v = if is_srf {
                        cols_expanded[ci].get(k).cloned().unwrap_or(SqlVal::Null)
                    } else {
                        cols_expanded[ci].first().cloned().unwrap_or(SqlVal::Null)
                    };
                    r.push(v);
                }
                produced.push(r);
            }
            produced
        } else {
            let mut out_row = Vec::with_capacity(expanded_items.len());
            for (_, item) in &expanded_items {
                match item {
                    ProjItem::ColIdx(i) => out_row.push(row[*i].clone()),
                    ProjItem::Expr(e) => out_row.push(eval_expr(ctx, e, &base_scope)?),
                }
            }
            vec![out_row]
        };

        for out_row in out_rows_for_input {
            let mut keys = Vec::with_capacity(order_exprs.len());
            if !order_exprs.is_empty() {
                let out_scope = RowScope::new(&out_schema, &out_row, Some(&base_scope));
                for ob in order_exprs {
                    let val = if let Expr::Value(v) = &ob.expr
                        && let Value::Number(s, _) = &v.value
                        && let Ok(pos) = s.parse::<usize>()
                        && pos >= 1
                        && pos <= out_row.len()
                    {
                        out_row[pos - 1].clone()
                    } else {
                        // Prefer base FROM scope for qualified/table columns, fall back to output aliases!
                        eval_expr(ctx, &ob.expr, &base_scope)
                            .or_else(|_| eval_expr(ctx, &ob.expr, &out_scope))?
                    };
                    keys.push(val);
                }
            }
            keyed.push((keys, out_row));
        }
    }

    if !order_exprs.is_empty() {
        sort_keyed_rows(&mut keyed, order_exprs);
    }

    Ok(Relation {
        schema: out_schema,
        rows: keyed.into_iter().map(|(_, r)| r).collect(),
    })
}

enum ProjItem<'a> {
    ColIdx(usize),
    Expr(&'a Expr),
}

fn eval_grouped_select(
    ctx: &QueryContext<'_>,
    sel: &Select,
    base: &Relation,
    group_exprs: &[Expr],
    outer: Option<&RowScope<'_>>,
    order_exprs: &[OrderByExpr],
) -> Result<Relation, SqlError> {
    // Build SELECT projection alias lookup for `GROUP BY alias` (PostgreSQL allows referencing
    // an output alias in `GROUP BY` when no input column has that name).
    let mut alias_exprs: BTreeMap<String, &Expr> = BTreeMap::new();
    for item in &sel.projection {
        if let SelectItem::ExprWithAlias { expr, alias } = item {
            alias_exprs.insert(ident_lower(alias), expr);
        }
    }

    // Resolve positional `GROUP BY 1, 2` and `GROUP BY <select_alias>` against select-list expressions.
    let resolved_groups: Vec<Expr> = group_exprs
        .iter()
        .map(|ge| {
            if let Expr::Value(v) = ge
                && let Value::Number(s, _) = &v.value
                && let Ok(pos) = s.parse::<usize>()
                && pos >= 1
                && let Some(item) = sel.projection.get(pos - 1)
            {
                match item {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                        return e.clone();
                    }
                    _ => {}
                }
            }
            if let Expr::Identifier(id) = ge {
                let name = ident_lower(id);
                let in_base = base.schema.iter().any(|(_, c)| c == &name);
                if !in_base && let Some(e) = alias_exprs.get(&name) {
                    return (*e).clone();
                }
            }
            ge.clone()
        })
        .collect();

    // Partition input rows into groups preserving first-seen order.
    let mut groups: Vec<(Vec<SqlVal>, Vec<usize>)> = Vec::new();
    let mut group_idx_map: BTreeMap<Vec<SqlVal>, usize> = BTreeMap::new();

    if resolved_groups.is_empty() {
        // Whole-table aggregation: ALWAYS produces 1 row even if input is empty (e.g. `SELECT COUNT(*) FROM empty` -> 0)!
        let all: Vec<usize> = (0..base.rows.len()).collect();
        groups.push((Vec::new(), all));
    } else {
        for (ridx, row) in base.rows.iter().enumerate() {
            let scope = RowScope::new(&base.schema, row, outer);
            let mut key = Vec::with_capacity(resolved_groups.len());
            for ge in &resolved_groups {
                key.push(eval_expr(ctx, ge, &scope)?);
            }
            if let Some(&gpos) = group_idx_map.get(&key) {
                groups[gpos].1.push(ridx);
            } else {
                let gpos = groups.len();
                group_idx_map.insert(key.clone(), gpos);
                groups.push((key, vec![ridx]));
            }
        }
    }

    let mut out_schema = Vec::new();
    let mut proj_exprs: Vec<&Expr> = Vec::new();
    for item in &sel.projection {
        match item {
            SelectItem::UnnamedExpr(e) => {
                out_schema.push((None, default_expr_name(e)));
                proj_exprs.push(e);
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                out_schema.push((None, ident_lower(alias)));
                proj_exprs.push(expr);
            }
            SelectItem::ExprWithAliases { expr, aliases } => {
                let cname = aliases
                    .first()
                    .map(ident_lower)
                    .unwrap_or_else(|| default_expr_name(expr));
                out_schema.push((None, cname));
                proj_exprs.push(expr);
            }
            _ => {
                return Err(SqlError::syntax(
                    "wildcard (*) cannot be used in aggregate/GROUP BY query",
                ));
            }
        }
    }

    // Collect every aggregate function leaf referenced in HAVING, projection, or ORDER BY
    // so each group evaluates them once and runs ALL outer expressions through the single `eval_expr`!
    let mut agg_funcs: Vec<&ast::Function> = Vec::new();
    if let Some(h) = &sel.having {
        collect_agg_funcs(h, &mut agg_funcs);
    }
    for e in &proj_exprs {
        collect_agg_funcs(e, &mut agg_funcs);
    }
    for ob in order_exprs {
        collect_agg_funcs(&ob.expr, &mut agg_funcs);
    }

    let mut keyed: Vec<(Vec<SqlVal>, Vec<SqlVal>)> = Vec::new();
    for (_, row_indices) in groups {
        let group_rows: Vec<&Vec<SqlVal>> = row_indices.iter().map(|&i| &base.rows[i]).collect();
        let mut agg_vals: BTreeMap<String, SqlVal> = BTreeMap::new();
        for f in &agg_funcs {
            let key = f.to_string();
            if let std::collections::btree_map::Entry::Vacant(e) = agg_vals.entry(key) {
                let fname = obj_name_last(&f.name);
                let val = eval_aggregate_func(ctx, &fname, f, &base.schema, &group_rows, outer)?;
                e.insert(val);
            }
        }
        let empty_row: Vec<SqlVal> = Vec::new();
        let group_scope = if let Some(first) = group_rows.first() {
            RowScope::with_overrides(&base.schema, first, outer, Some(&agg_vals))
        } else {
            RowScope::with_overrides(&[], &empty_row, outer, Some(&agg_vals))
        };

        if let Some(having) = &sel.having
            && eval_expr(ctx, having, &group_scope)?.as_bool() != Some(true)
        {
            continue;
        }
        let mut out_row = Vec::with_capacity(proj_exprs.len());
        for e in &proj_exprs {
            out_row.push(eval_expr(ctx, e, &group_scope)?);
        }
        let mut keys = Vec::with_capacity(order_exprs.len());
        if !order_exprs.is_empty() {
            let out_scope = RowScope::with_overrides(
                &out_schema,
                &out_row,
                Some(&group_scope),
                Some(&agg_vals),
            );
            for ob in order_exprs {
                let val = if let Expr::Value(v) = &ob.expr
                    && let Value::Number(s, _) = &v.value
                    && let Ok(pos) = s.parse::<usize>()
                    && pos >= 1
                    && pos <= out_row.len()
                {
                    out_row[pos - 1].clone()
                } else {
                    eval_expr(ctx, &ob.expr, &group_scope)
                        .or_else(|_| eval_expr(ctx, &ob.expr, &out_scope))?
                };
                keys.push(val);
            }
        }
        keyed.push((keys, out_row));
    }

    if !order_exprs.is_empty() {
        sort_keyed_rows(&mut keyed, order_exprs);
    }

    Ok(Relation {
        schema: out_schema,
        rows: keyed.into_iter().map(|(_, r)| r).collect(),
    })
}

fn is_agg_func_name(name: &str) -> bool {
    matches!(
        name,
        "count"
            | "sum"
            | "min"
            | "max"
            | "avg"
            | "bool_and"
            | "bool_or"
            | "string_agg"
            | "array_agg"
    )
}

fn select_item_has_agg(item: &SelectItem) -> bool {
    match item {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => expr_has_agg(e),
        _ => false,
    }
}

fn expr_has_agg(expr: &Expr) -> bool {
    let mut aggs = Vec::new();
    collect_agg_funcs(expr, &mut aggs);
    !aggs.is_empty()
}

fn collect_agg_funcs<'a>(expr: &'a Expr, out: &mut Vec<&'a ast::Function>) {
    match expr {
        Expr::Function(f) => {
            if f.over.is_none() && is_agg_func_name(&obj_name_last(&f.name)) {
                out.push(f);
                return;
            }
            for a in func_arg_exprs(&f.args) {
                collect_agg_funcs(a, out);
            }
        }
        Expr::BinaryOp { left, right, .. } => {
            collect_agg_funcs(left, out);
            collect_agg_funcs(right, out);
        }
        Expr::UnaryOp { expr, .. }
        | Expr::Nested(expr)
        | Expr::Cast { expr, .. }
        | Expr::Extract { expr, .. }
        | Expr::Floor { expr, .. }
        | Expr::Ceil { expr, .. }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsTrue(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotFalse(expr) => collect_agg_funcs(expr, out),
        Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => {
            collect_agg_funcs(a, out);
            collect_agg_funcs(b, out);
        }
        Expr::CompoundFieldAccess { root, access_chain } => {
            collect_agg_funcs(root, out);
            for acc in access_chain {
                if let ast::AccessExpr::Subscript(ast::Subscript::Index { index }) = acc {
                    collect_agg_funcs(index, out);
                }
            }
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                collect_agg_funcs(o, out);
            }
            for c in conditions {
                collect_agg_funcs(&c.condition, out);
                collect_agg_funcs(&c.result, out);
            }
            if let Some(e) = else_result {
                collect_agg_funcs(e, out);
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_agg_funcs(expr, out);
            collect_agg_funcs(low, out);
            collect_agg_funcs(high, out);
        }
        Expr::In { expr, target, .. } => {
            collect_agg_funcs(expr, out);
            if let ast::InTarget::List(list) = target {
                for it in list {
                    collect_agg_funcs(it, out);
                }
            }
        }
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            collect_agg_funcs(expr, out);
            collect_agg_funcs(pattern, out);
        }
        Expr::AnyOp { left, right, .. } => {
            collect_agg_funcs(left, out);
            collect_agg_funcs(right, out);
        }
        Expr::Array(arr) => {
            for e in &arr.elem {
                collect_agg_funcs(e, out);
            }
        }
        _ => {}
    }
}

fn eval_aggregate_func(
    ctx: &QueryContext<'_>,
    fname: &str,
    func: &ast::Function,
    schema: &[(Option<String>, String)],
    group_rows: &[&Vec<SqlVal>],
    outer: Option<&RowScope<'_>>,
) -> Result<SqlVal, SqlError> {
    // Apply PostgreSQL `FILTER (WHERE cond)` once up front for ALL aggregate functions!
    let filtered_owned: Vec<&Vec<SqlVal>>;
    let rows: &[&Vec<SqlVal>] = if let Some(filter_expr) = &func.filter {
        let mut kept = Vec::new();
        for row in group_rows {
            let scope = RowScope::new(schema, row, outer);
            if eval_expr(ctx, filter_expr, &scope)?.as_bool() == Some(true) {
                kept.push(*row);
            }
        }
        filtered_owned = kept;
        &filtered_owned
    } else {
        group_rows
    };

    let (distinct, arg_list) = match &func.args {
        FunctionArguments::List(l) => (
            matches!(
                l.duplicate_treatment,
                Some(ast::DuplicateTreatment::Distinct)
            ),
            l.args.as_slice(),
        ),
        _ => (false, &[][..]),
    };

    if fname == "count" {
        let is_star = arg_list.is_empty()
            || matches!(
                arg_list.first(),
                Some(FunctionArg::Unnamed(
                    FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_)
                ))
            );
        if is_star {
            return Ok(SqlVal::Int(rows.len() as i64));
        }
        let arg_e = extract_func_arg_expr(&arg_list[0])?;
        let mut vals = Vec::new();
        for row in rows {
            let scope = RowScope::new(schema, row, outer);
            let v = eval_expr(ctx, arg_e, &scope)?;
            if !v.is_null() {
                vals.push(v);
            }
        }
        if distinct {
            let uniq: BTreeSet<SqlVal> = vals.into_iter().collect();
            return Ok(SqlVal::Int(uniq.len() as i64));
        }
        return Ok(SqlVal::Int(vals.len() as i64));
    }

    if fname == "array_agg" {
        let elems = eval_array_agg_vals(ctx, func, schema, rows, outer)?;
        if elems.is_empty() {
            return Ok(SqlVal::Null);
        }
        return Ok(SqlVal::Array(elems));
    }

    let arg_e = arg_list
        .first()
        .ok_or_else(|| SqlError::syntax(format!("{fname}() requires an argument")))
        .and_then(extract_func_arg_expr)?;

    let mut vals = Vec::new();
    for row in rows {
        let scope = RowScope::new(schema, row, outer);
        let v = eval_expr(ctx, arg_e, &scope)?;
        if !v.is_null() {
            vals.push(v);
        }
    }
    if distinct {
        let uniq: BTreeSet<SqlVal> = vals.into_iter().collect();
        vals = uniq.into_iter().collect();
    }
    if vals.is_empty() {
        return Ok(SqlVal::Null);
    }

    match fname {
        "sum" => {
            if vals.iter().all(|v| matches!(v, SqlVal::Int(_))) {
                let sum: i64 = vals
                    .iter()
                    .map(|v| match v {
                        SqlVal::Int(n) => *n,
                        _ => 0,
                    })
                    .sum();
                Ok(SqlVal::Int(sum))
            } else {
                let sum: f64 = vals.iter().filter_map(SqlVal::as_f64).sum();
                Ok(SqlVal::Float(sum))
            }
        }
        "avg" => {
            let count = vals.len() as f64;
            let sum: f64 = vals.iter().filter_map(SqlVal::as_f64).sum();
            Ok(SqlVal::Float(sum / count))
        }
        "min" => Ok(vals.into_iter().min().unwrap_or(SqlVal::Null)),
        "max" => Ok(vals.into_iter().max().unwrap_or(SqlVal::Null)),
        "bool_and" => Ok(SqlVal::Bool(vals.iter().all(|v| v.as_bool() == Some(true)))),
        "bool_or" => Ok(SqlVal::Bool(vals.iter().any(|v| v.as_bool() == Some(true)))),
        "string_agg" => {
            let sep = if let Some(sep_arg) = arg_list.get(1) {
                let se = extract_func_arg_expr(sep_arg)?;
                let empty_scope = RowScope::empty(outer);
                eval_expr(ctx, se, &empty_scope)?
                    .to_pg_text()
                    .unwrap_or_default()
            } else {
                ",".to_string()
            };
            let joined = vals
                .iter()
                .filter_map(SqlVal::to_pg_text)
                .collect::<Vec<_>>()
                .join(&sep);
            Ok(SqlVal::Text(joined))
        }
        _ => Err(SqlError::feature_not_supported(format!(
            "unsupported aggregate: {fname}"
        ))),
    }
}

fn eval_array_agg_vals(
    ctx: &QueryContext<'_>,
    func: &ast::Function,
    schema: &[(Option<String>, String)],
    group_rows: &[&Vec<SqlVal>],
    outer: Option<&RowScope<'_>>,
) -> Result<Vec<SqlVal>, SqlError> {
    let (distinct, arg_list, clauses) = match &func.args {
        FunctionArguments::List(l) => (
            matches!(
                l.duplicate_treatment,
                Some(ast::DuplicateTreatment::Distinct)
            ),
            l.args.as_slice(),
            l.clauses.as_slice(),
        ),
        _ => (false, &[][..], &[][..]),
    };
    let arg_e = arg_list
        .first()
        .ok_or_else(|| SqlError::syntax("array_agg() requires an argument"))
        .and_then(extract_func_arg_expr)?;

    let mut order_exprs: Vec<&ast::OrderByExpr> = Vec::new();
    for c in clauses {
        if let ast::FunctionArgumentClause::OrderBy(obs) = c {
            order_exprs.extend(obs.iter());
        }
    }

    let mut items: Vec<(SqlVal, Vec<SqlVal>)> = Vec::with_capacity(group_rows.len());
    for row in group_rows {
        let scope = RowScope::new(schema, row, outer);
        let val = eval_expr(ctx, arg_e, &scope)?;
        let mut keys = Vec::with_capacity(order_exprs.len());
        for ob in &order_exprs {
            keys.push(eval_expr(ctx, &ob.expr, &scope)?);
        }
        items.push((val, keys));
    }

    if !order_exprs.is_empty() {
        items.sort_by(|a, b| {
            for (i, ob) in order_exprs.iter().enumerate() {
                let asc = !matches!(ob.options.sort, Some(ast::OrderBySort::Desc));
                let nulls_first = ob.options.nulls_first.unwrap_or(!asc);
                let ord = match (a.1[i].is_null(), b.1[i].is_null()) {
                    (true, true) => Ordering::Equal,
                    (true, false) => {
                        if nulls_first {
                            Ordering::Less
                        } else {
                            Ordering::Greater
                        }
                    }
                    (false, true) => {
                        if nulls_first {
                            Ordering::Greater
                        } else {
                            Ordering::Less
                        }
                    }
                    (false, false) => {
                        let base = a.1[i].cmp(&b.1[i]);
                        if asc { base } else { base.reverse() }
                    }
                };
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            Ordering::Equal
        });
    }

    let mut out: Vec<SqlVal> = items.into_iter().map(|(v, _)| v).collect();
    if distinct {
        let mut seen = BTreeSet::new();
        out.retain(|v| seen.insert(v.clone()));
    }
    Ok(out)
}

fn apply_access_expr(
    cur: SqlVal,
    acc: &ast::AccessExpr,
    mut eval_idx: impl FnMut(&Expr) -> Result<SqlVal, SqlError>,
) -> Result<SqlVal, SqlError> {
    if cur.is_null() {
        return Ok(SqlVal::Null);
    }
    match acc {
        ast::AccessExpr::Subscript(ast::Subscript::Index { index }) => {
            let idx_val = eval_idx(index)?;
            let Some(idx) = idx_val.as_i64() else {
                return Ok(SqlVal::Null);
            };
            if idx < 1 {
                return Ok(SqlVal::Null);
            }
            if let SqlVal::Array(elems) = cur {
                return Ok(elems
                    .get((idx - 1) as usize)
                    .cloned()
                    .unwrap_or(SqlVal::Null));
            }
            let s = cur.to_pg_text().unwrap_or_default();
            let elems = parse_pg_array_text(&s);
            let Some(elem) = elems.get((idx - 1) as usize) else {
                return Ok(SqlVal::Null);
            };
            if elem == "NULL" {
                Ok(SqlVal::Null)
            } else {
                Ok(SqlVal::Text(elem.clone()))
            }
        }
        other => Err(SqlError::feature_not_supported(format!(
            "unsupported field access: {other}"
        ))),
    }
}

/// Column binding scope for evaluating expressions (supports correlated outer scopes
/// and pre-computed aggregate / window function overrides so ONE `eval_expr` handles all queries!).
pub struct RowScope<'a> {
    pub schema: &'a [(Option<String>, String)],
    pub row: &'a [SqlVal],
    pub outer: Option<&'a RowScope<'a>>,
    pub fn_overrides: Option<&'a BTreeMap<String, SqlVal>>,
}

impl<'a> RowScope<'a> {
    pub fn new(
        schema: &'a [(Option<String>, String)],
        row: &'a [SqlVal],
        outer: Option<&'a RowScope<'a>>,
    ) -> Self {
        Self {
            schema,
            row,
            outer,
            fn_overrides: None,
        }
    }

    pub fn with_overrides(
        schema: &'a [(Option<String>, String)],
        row: &'a [SqlVal],
        outer: Option<&'a RowScope<'a>>,
        fn_overrides: Option<&'a BTreeMap<String, SqlVal>>,
    ) -> Self {
        Self {
            schema,
            row,
            outer,
            fn_overrides,
        }
    }

    pub fn empty(outer: Option<&'a RowScope<'a>>) -> Self {
        Self {
            schema: &[],
            row: &[],
            outer,
            fn_overrides: None,
        }
    }

    pub fn lookup(&self, qual: Option<&str>, col: &str) -> Result<SqlVal, SqlError> {
        // First match qualified or unqualified in current scope.
        for (i, (q, c)) in self.schema.iter().enumerate() {
            if c == col && (qual.is_none() || q.as_deref() == qual) {
                return Ok(self.row.get(i).cloned().unwrap_or(SqlVal::Null));
            }
        }
        if let Some(parent) = self.outer {
            return parent.lookup(qual, col);
        }
        let full = match qual {
            Some(q) => format!("{q}.{col}"),
            None => col.to_string(),
        };
        Err(SqlError::undefined_column(&full))
    }
}

/// Evaluate a scalar SQL expression against `scope` with full PostgreSQL 3-valued logic.
pub fn eval_expr(
    ctx: &QueryContext<'_>,
    expr: &Expr,
    scope: &RowScope<'_>,
) -> Result<SqlVal, SqlError> {
    match expr {
        Expr::Value(v) => eval_ast_value(&v.value),
        Expr::Identifier(id) => {
            let name = ident_lower(id);
            match name.as_str() {
                "current_user" => Ok(SqlVal::Text("postgres".into())),
                "current_schema" => Ok(SqlVal::Text("public".into())),
                _ => scope.lookup(None, &name),
            }
        }
        Expr::CompoundIdentifier(parts) => {
            if parts.len() >= 2 {
                let q = ident_lower(&parts[parts.len() - 2]);
                let c = ident_lower(&parts[parts.len() - 1]);
                scope.lookup(Some(&q), &c)
            } else if let Some(p) = parts.first() {
                scope.lookup(None, &ident_lower(p))
            } else {
                Err(SqlError::syntax("empty compound identifier"))
            }
        }
        Expr::Nested(inner) => eval_expr(ctx, inner, scope),
        Expr::UnaryOp { op, expr } => {
            let v = eval_expr(ctx, expr, scope)?;
            eval_unary_op(op, v)
        }
        Expr::BinaryOp { left, op, right } => {
            // Short-circuit 3-valued AND / OR properly.
            if matches!(op, BinaryOperator::And) {
                let l = eval_expr(ctx, left, scope)?.as_bool();
                if l == Some(false) {
                    return Ok(SqlVal::Bool(false));
                }
                let r = eval_expr(ctx, right, scope)?.as_bool();
                return Ok(match (l, r) {
                    (Some(true), Some(true)) => SqlVal::Bool(true),
                    (_, Some(false)) => SqlVal::Bool(false),
                    _ => SqlVal::Null,
                });
            }
            if matches!(op, BinaryOperator::Or) {
                let l = eval_expr(ctx, left, scope)?.as_bool();
                if l == Some(true) {
                    return Ok(SqlVal::Bool(true));
                }
                let r = eval_expr(ctx, right, scope)?.as_bool();
                return Ok(match (l, r) {
                    (Some(false), Some(false)) => SqlVal::Bool(false),
                    (_, Some(true)) => SqlVal::Bool(true),
                    _ => SqlVal::Null,
                });
            }
            let l = eval_expr(ctx, left, scope)?;
            let r = eval_expr(ctx, right, scope)?;
            eval_binary_op(op, l, r)
        }
        Expr::IsNull(e) => Ok(SqlVal::Bool(eval_expr(ctx, e, scope)?.is_null())),
        Expr::IsNotNull(e) => Ok(SqlVal::Bool(!eval_expr(ctx, e, scope)?.is_null())),
        Expr::IsTrue(e) => Ok(SqlVal::Bool(
            eval_expr(ctx, e, scope)?.as_bool() == Some(true),
        )),
        Expr::IsNotTrue(e) => Ok(SqlVal::Bool(
            eval_expr(ctx, e, scope)?.as_bool() != Some(true),
        )),
        Expr::IsFalse(e) => Ok(SqlVal::Bool(
            eval_expr(ctx, e, scope)?.as_bool() == Some(false),
        )),
        Expr::IsNotFalse(e) => Ok(SqlVal::Bool(
            eval_expr(ctx, e, scope)?.as_bool() != Some(false),
        )),
        Expr::IsDistinctFrom(a, b) => {
            let va = eval_expr(ctx, a, scope)?;
            let vb = eval_expr(ctx, b, scope)?;
            let distinct = match (va.is_null(), vb.is_null()) {
                (true, true) => false,
                (true, false) | (false, true) => true,
                (false, false) => va.cmp_3val(&vb) != Some(Ordering::Equal),
            };
            Ok(SqlVal::Bool(distinct))
        }
        Expr::IsNotDistinctFrom(a, b) => {
            let va = eval_expr(ctx, a, scope)?;
            let vb = eval_expr(ctx, b, scope)?;
            let same = match (va.is_null(), vb.is_null()) {
                (true, true) => true,
                (true, false) | (false, true) => false,
                (false, false) => va.cmp_3val(&vb) == Some(Ordering::Equal),
            };
            Ok(SqlVal::Bool(same))
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let v = eval_expr(ctx, expr, scope)?;
            let lo = eval_expr(ctx, low, scope)?;
            let hi = eval_expr(ctx, high, scope)?;
            let ge = v.cmp_3val(&lo).map(|o| o != Ordering::Less);
            let le = v.cmp_3val(&hi).map(|o| o != Ordering::Greater);
            let inside = match (ge, le) {
                (Some(true), Some(true)) => Some(true),
                (Some(false), _) | (_, Some(false)) => Some(false),
                _ => None,
            };
            Ok(match inside {
                Some(b) => SqlVal::Bool(if *negated { !b } else { b }),
                None => SqlVal::Null,
            })
        }
        Expr::In {
            expr,
            target,
            negated,
            ..
        } => match target {
            ast::InTarget::List(list) => {
                let v = eval_expr(ctx, expr, scope)?;
                if list.is_empty() {
                    return Ok(SqlVal::Bool(*negated));
                }
                if v.is_null() {
                    return Ok(SqlVal::Null);
                }
                let mut saw_null = false;
                for item in list {
                    let iv = eval_expr(ctx, item, scope)?;
                    if iv.is_null() {
                        saw_null = true;
                        continue;
                    }
                    if v.cmp_3val(&iv) == Some(Ordering::Equal) {
                        return Ok(SqlVal::Bool(!negated));
                    }
                }
                if saw_null {
                    Ok(SqlVal::Null)
                } else {
                    Ok(SqlVal::Bool(*negated))
                }
            }
            ast::InTarget::Subquery(subquery) => {
                let v = eval_expr(ctx, expr, scope)?;
                let sub = eval_query_with_outer(ctx, subquery, Some(scope))?;
                if sub.rows.is_empty() {
                    return Ok(SqlVal::Bool(*negated));
                }
                if v.is_null() {
                    return Ok(SqlVal::Null);
                }
                let mut saw_null = false;
                for row in &sub.rows {
                    let iv = row.first().cloned().unwrap_or(SqlVal::Null);
                    if iv.is_null() {
                        saw_null = true;
                        continue;
                    }
                    if v.cmp_3val(&iv) == Some(Ordering::Equal) {
                        return Ok(SqlVal::Bool(!negated));
                    }
                }
                if saw_null {
                    Ok(SqlVal::Null)
                } else {
                    Ok(SqlVal::Bool(*negated))
                }
            }
            ast::InTarget::Table { name, .. } => {
                let v = eval_expr(ctx, expr, scope)?;
                let sub = ctx.load_relation(name, None)?;
                if sub.rows.is_empty() {
                    return Ok(SqlVal::Bool(*negated));
                }
                if v.is_null() {
                    return Ok(SqlVal::Null);
                }
                let mut saw_null = false;
                for row in &sub.rows {
                    let iv = row.first().cloned().unwrap_or(SqlVal::Null);
                    if iv.is_null() {
                        saw_null = true;
                        continue;
                    }
                    if v.cmp_3val(&iv) == Some(Ordering::Equal) {
                        return Ok(SqlVal::Bool(!negated));
                    }
                }
                if saw_null {
                    Ok(SqlVal::Null)
                } else {
                    Ok(SqlVal::Bool(*negated))
                }
            }
            ast::InTarget::Unnest(_) => Err(SqlError::feature_not_supported("IN UNNEST")),
        },
        Expr::Exists { subquery, negated } => {
            let sub = eval_query_with_outer(ctx, subquery, Some(scope))?;
            let exists = !sub.rows.is_empty();
            Ok(SqlVal::Bool(if *negated { !exists } else { exists }))
        }
        Expr::Subquery(subquery) => {
            let sub = eval_query_with_outer(ctx, subquery, Some(scope))?;
            if sub.rows.len() > 1 {
                return Err(SqlError::new(
                    "21000",
                    "more than one row returned by a subquery used as an expression",
                ));
            }
            Ok(sub
                .rows
                .first()
                .and_then(|r| r.first())
                .cloned()
                .unwrap_or(SqlVal::Null))
        }
        Expr::Like {
            negated,
            expr,
            pattern,
            escape_char,
            ..
        } => {
            let v = eval_expr(ctx, expr, scope)?;
            let p = eval_expr(ctx, pattern, scope)?;
            let (Some(vs), Some(ps)) = (v.to_pg_text(), p.to_pg_text()) else {
                return Ok(SqlVal::Null);
            };
            let esc = match escape_char {
                Some(esc_e) => eval_expr(ctx, esc_e, scope)?
                    .to_pg_text()
                    .and_then(|s| s.chars().next())
                    .unwrap_or('\\'),
                None => '\\',
            };
            let m = sql_like(&vs, &ps, esc, false);
            Ok(SqlVal::Bool(if *negated { !m } else { m }))
        }
        Expr::ILike {
            negated,
            expr,
            pattern,
            escape_char,
            ..
        } => {
            let v = eval_expr(ctx, expr, scope)?;
            let p = eval_expr(ctx, pattern, scope)?;
            let (Some(vs), Some(ps)) = (v.to_pg_text(), p.to_pg_text()) else {
                return Ok(SqlVal::Null);
            };
            let esc = match escape_char {
                Some(esc_e) => eval_expr(ctx, esc_e, scope)?
                    .to_pg_text()
                    .and_then(|s| s.chars().next())
                    .unwrap_or('\\'),
                None => '\\',
            };
            let m = sql_like(&vs, &ps, esc, true);
            Ok(SqlVal::Bool(if *negated { !m } else { m }))
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            let op_val = match operand {
                Some(op_e) => Some(eval_expr(ctx, op_e, scope)?),
                None => None,
            };
            for cw in conditions {
                let cond_v = eval_expr(ctx, &cw.condition, scope)?;
                let matched = match &op_val {
                    Some(ov) => ov.cmp_3val(&cond_v) == Some(Ordering::Equal),
                    None => cond_v.as_bool() == Some(true),
                };
                if matched {
                    return eval_expr(ctx, &cw.result, scope);
                }
            }
            match else_result {
                Some(el) => eval_expr(ctx, el, scope),
                None => Ok(SqlVal::Null),
            }
        }
        Expr::Cast {
            expr, data_type, ..
        } => {
            let v = eval_expr(ctx, expr, scope)?;
            if v.is_null() {
                return Ok(SqlVal::Null);
            }
            if matches!(data_type, DataType::Interval { .. })
                || matches!(data_type, DataType::Custom(n, _) if obj_name_last(n) == "interval")
            {
                return match v.as_interval() {
                    Some((months, micros)) => Ok(SqlVal::Interval { months, micros }),
                    None => Err(SqlError::data_exception(format!(
                        "invalid input syntax for type interval: {v:?}"
                    ))),
                };
            }
            v.coerce(SqlType::from_ast(data_type))
        }
        Expr::Extract { field, expr, .. } => {
            let v = eval_expr(ctx, expr, scope)?;
            eval_extract(field, v)
        }
        Expr::Function(f) => {
            if let Some(overrides) = scope.fn_overrides
                && let Some(val) = overrides.get(&f.to_string())
            {
                return Ok(val.clone());
            }
            let fname = obj_name_last(&f.name);
            if fname == "make_interval" {
                return eval_make_interval(ctx, &f.args, scope);
            }
            let args = func_arg_exprs(&f.args);
            let mut vals = Vec::with_capacity(args.len());
            for a in args {
                vals.push(eval_expr(ctx, a, scope)?);
            }
            eval_scalar_func_vals(ctx, &fname, &vals)
        }
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            let s = match eval_expr(ctx, expr, scope)?.to_pg_text() {
                Some(s) => s,
                None => return Ok(SqlVal::Null),
            };
            let start_1 = match substring_from {
                Some(e) => match eval_expr(ctx, e, scope)?.as_i64() {
                    Some(n) => n,
                    None => return Ok(SqlVal::Null),
                },
                None => 1,
            };
            let len = match substring_for {
                Some(e) => match eval_expr(ctx, e, scope)?.as_i64() {
                    Some(n) => Some(n.max(0) as usize),
                    None => return Ok(SqlVal::Null),
                },
                None => None,
            };
            Ok(SqlVal::Text(pg_substring(&s, start_1, len)))
        }
        Expr::Trim {
            expr,
            trim_where,
            trim_what,
            ..
        } => {
            let Some(s) = eval_expr(ctx, expr, scope)?.to_pg_text() else {
                return Ok(SqlVal::Null);
            };
            let chars_str = match trim_what {
                Some(w) => eval_expr(ctx, w, scope)?
                    .to_pg_text()
                    .unwrap_or_else(|| " ".into()),
                None => " ".to_string(),
            };
            let pat: Vec<char> = chars_str.chars().collect();
            let res = match trim_where {
                Some(ast::TrimWhereField::Leading) => s.trim_start_matches(pat.as_slice()),
                Some(ast::TrimWhereField::Trailing) => s.trim_end_matches(pat.as_slice()),
                _ => s.trim_matches(pat.as_slice()),
            };
            Ok(SqlVal::Text(res.to_string()))
        }
        Expr::Position { expr, r#in } => {
            let (Some(sub), Some(s)) = (
                eval_expr(ctx, expr, scope)?.to_pg_text(),
                eval_expr(ctx, r#in, scope)?.to_pg_text(),
            ) else {
                return Ok(SqlVal::Null);
            };
            let pos = s.find(&sub).map_or(0, |b| s[..b].chars().count() + 1);
            Ok(SqlVal::Int(pos as i64))
        }
        Expr::Floor { expr, .. } => match eval_expr(ctx, expr, scope)? {
            SqlVal::Null => Ok(SqlVal::Null),
            SqlVal::Int(n) => Ok(SqlVal::Int(n)),
            v => Ok(v
                .as_f64()
                .map_or(SqlVal::Null, |f| SqlVal::Float(f.floor()))),
        },
        Expr::Ceil { expr, .. } => match eval_expr(ctx, expr, scope)? {
            SqlVal::Null => Ok(SqlVal::Null),
            SqlVal::Int(n) => Ok(SqlVal::Int(n)),
            v => Ok(v.as_f64().map_or(SqlVal::Null, |f| SqlVal::Float(f.ceil()))),
        },
        Expr::AnyOp {
            left,
            compare_op,
            right,
            ..
        } => {
            let l = eval_expr(ctx, left, scope)?;
            let r = eval_expr(ctx, right, scope)?;
            let elems: Vec<SqlVal> = match r {
                SqlVal::Null => return Ok(SqlVal::Bool(false)),
                SqlVal::Array(es) => es,
                other => match other.to_pg_text() {
                    Some(rs) => parse_pg_array_text(&rs)
                        .into_iter()
                        .map(|s| {
                            if s == "NULL" {
                                SqlVal::Null
                            } else {
                                SqlVal::Text(s)
                            }
                        })
                        .collect(),
                    None => return Ok(SqlVal::Bool(false)),
                },
            };
            if elems.is_empty() {
                return Ok(SqlVal::Bool(false));
            }
            if l.is_null() {
                return Ok(SqlVal::Null);
            }
            for rv in elems {
                if eval_binary_op(compare_op, l.clone(), rv)?.as_bool() == Some(true) {
                    return Ok(SqlVal::Bool(true));
                }
            }
            Ok(SqlVal::Bool(false))
        }
        Expr::Array(arr) => {
            let mut elems = Vec::with_capacity(arr.elem.len());
            for e in &arr.elem {
                elems.push(eval_expr(ctx, e, scope)?);
            }
            Ok(SqlVal::Array(elems))
        }
        Expr::Interval(iv) => {
            let v = eval_expr(ctx, &iv.value, scope)?;
            let Some(raw) = v.to_pg_text() else {
                return Ok(SqlVal::Null);
            };
            let spec = if let Some(lf) = &iv.leading_field {
                format!("{raw} {lf}")
            } else {
                raw
            };
            let (months, micros) = parse_pg_interval(&spec).ok_or_else(|| {
                SqlError::data_exception(format!(
                    "invalid input syntax for type interval: \"{spec}\""
                ))
            })?;
            Ok(SqlVal::Interval { months, micros })
        }
        Expr::TypedString(ts) => {
            let s = match &ts.value.value {
                Value::SingleQuotedString(s)
                | Value::DoubleQuotedString(s)
                | Value::EscapedStringLiteral(s) => s.clone(),
                other => other.to_string(),
            };
            SqlVal::Text(s).coerce(SqlType::from_ast(&ts.data_type))
        }
        Expr::CompoundFieldAccess { root, access_chain } => {
            let mut cur = eval_expr(ctx, root, scope)?;
            for acc in access_chain {
                cur = apply_access_expr(cur, acc, |idx_e| eval_expr(ctx, idx_e, scope))?;
            }
            Ok(cur)
        }
        other => Err(SqlError::feature_not_supported(format!(
            "unsupported expression: {other}"
        ))),
    }
}

fn eval_ast_value(val: &Value) -> Result<SqlVal, SqlError> {
    match val {
        Value::Null => Ok(SqlVal::Null),
        Value::Boolean(b) => Ok(SqlVal::Bool(*b)),
        Value::Number(s, _) => {
            if let Ok(i) = s.parse::<i64>() {
                Ok(SqlVal::Int(i))
            } else if let Ok(f) = s.parse::<f64>() {
                Ok(SqlVal::Float(f))
            } else {
                Err(SqlError::data_exception(format!(
                    "invalid numeric literal: {s}"
                )))
            }
        }
        Value::SingleQuotedString(s)
        | Value::DoubleQuotedString(s)
        | Value::EscapedStringLiteral(s) => Ok(SqlVal::Text(s.clone())),
        Value::DollarQuotedString(d) => Ok(SqlVal::Text(d.value.clone())),
        other => Err(SqlError::feature_not_supported(format!(
            "unsupported literal value: {other:?}"
        ))),
    }
}

fn eval_unary_op(op: &UnaryOperator, v: SqlVal) -> Result<SqlVal, SqlError> {
    if v.is_null() {
        return Ok(SqlVal::Null);
    }
    match op {
        UnaryOperator::Not => Ok(v.as_bool().map_or(SqlVal::Null, |b| SqlVal::Bool(!b))),
        UnaryOperator::Minus => match v {
            SqlVal::Int(n) => Ok(SqlVal::Int(n.wrapping_neg())),
            SqlVal::Float(f) => Ok(SqlVal::Float(-f)),
            SqlVal::Interval { months, micros } => Ok(SqlVal::Interval {
                months: months.wrapping_neg(),
                micros: micros.wrapping_neg(),
            }),
            other => Err(SqlError::data_exception(format!(
                "cannot negate value: {other:?}"
            ))),
        },
        UnaryOperator::Plus => Ok(v),
        other => Err(SqlError::feature_not_supported(format!(
            "unsupported unary operator: {other:?}"
        ))),
    }
}

fn eval_binary_op(op: &BinaryOperator, l: SqlVal, r: SqlVal) -> Result<SqlVal, SqlError> {
    if l.is_null() || r.is_null() {
        return Ok(SqlVal::Null);
    }
    match op {
        BinaryOperator::Eq => Ok(l
            .cmp_3val(&r)
            .map_or(SqlVal::Null, |o| SqlVal::Bool(o == Ordering::Equal))),
        BinaryOperator::NotEq => Ok(l
            .cmp_3val(&r)
            .map_or(SqlVal::Null, |o| SqlVal::Bool(o != Ordering::Equal))),
        BinaryOperator::Lt => Ok(l
            .cmp_3val(&r)
            .map_or(SqlVal::Null, |o| SqlVal::Bool(o == Ordering::Less))),
        BinaryOperator::LtEq => Ok(l
            .cmp_3val(&r)
            .map_or(SqlVal::Null, |o| SqlVal::Bool(o != Ordering::Greater))),
        BinaryOperator::Gt => Ok(l
            .cmp_3val(&r)
            .map_or(SqlVal::Null, |o| SqlVal::Bool(o == Ordering::Greater))),
        BinaryOperator::GtEq => Ok(l
            .cmp_3val(&r)
            .map_or(SqlVal::Null, |o| SqlVal::Bool(o != Ordering::Less))),
        BinaryOperator::StringConcat => Ok(SqlVal::Text(format!(
            "{}{}",
            l.to_pg_text().unwrap_or_default(),
            r.to_pg_text().unwrap_or_default()
        ))),
        BinaryOperator::Plus => match (&l, &r) {
            (SqlVal::Int(a), SqlVal::Int(b)) => Ok(SqlVal::Int(a.wrapping_add(*b))),
            (SqlVal::Timestamptz(us), SqlVal::Interval { months, micros })
            | (SqlVal::Interval { months, micros }, SqlVal::Timestamptz(us)) => Ok(
                SqlVal::Timestamptz(add_interval_to_timestamptz(*us, *months, *micros)),
            ),
            (SqlVal::Text(s), SqlVal::Interval { months, micros })
            | (SqlVal::Interval { months, micros }, SqlVal::Text(s))
                if parse_pg_timestamptz_to_pg_micros(s).is_some() =>
            {
                let us = parse_pg_timestamptz_to_pg_micros(s).unwrap_or(0);
                Ok(SqlVal::Timestamptz(add_interval_to_timestamptz(
                    us, *months, *micros,
                )))
            }
            (
                SqlVal::Interval {
                    months: m1,
                    micros: u1,
                },
                SqlVal::Interval {
                    months: m2,
                    micros: u2,
                },
            ) => Ok(SqlVal::Interval {
                months: m1.saturating_add(*m2),
                micros: u1.saturating_add(*u2),
            }),
            _ => match (l.as_f64(), r.as_f64()) {
                (Some(a), Some(b)) => Ok(SqlVal::Float(a + b)),
                _ => Err(SqlError::data_exception("invalid operands for '+'")),
            },
        },
        BinaryOperator::Minus => match (&l, &r) {
            (SqlVal::Int(a), SqlVal::Int(b)) => Ok(SqlVal::Int(a.wrapping_sub(*b))),
            (SqlVal::Timestamptz(us), SqlVal::Interval { months, micros }) => Ok(
                SqlVal::Timestamptz(add_interval_to_timestamptz(*us, -*months, -*micros)),
            ),
            (SqlVal::Text(s), SqlVal::Interval { months, micros })
                if parse_pg_timestamptz_to_pg_micros(s).is_some() =>
            {
                let us = parse_pg_timestamptz_to_pg_micros(s).unwrap_or(0);
                Ok(SqlVal::Timestamptz(add_interval_to_timestamptz(
                    us, -*months, -*micros,
                )))
            }
            (SqlVal::Timestamptz(a), SqlVal::Timestamptz(b)) => Ok(SqlVal::Interval {
                months: 0,
                micros: a.saturating_sub(*b),
            }),
            (
                SqlVal::Interval {
                    months: m1,
                    micros: u1,
                },
                SqlVal::Interval {
                    months: m2,
                    micros: u2,
                },
            ) => Ok(SqlVal::Interval {
                months: m1.saturating_sub(*m2),
                micros: u1.saturating_sub(*u2),
            }),
            _ => match (l.as_f64(), r.as_f64()) {
                (Some(a), Some(b)) => Ok(SqlVal::Float(a - b)),
                _ => Err(SqlError::data_exception("invalid operands for '-'")),
            },
        },
        BinaryOperator::Multiply => match (&l, &r) {
            (SqlVal::Int(a), SqlVal::Int(b)) => Ok(SqlVal::Int(a.wrapping_mul(*b))),
            (SqlVal::Interval { months, micros }, other)
            | (other, SqlVal::Interval { months, micros })
                if other.as_f64().is_some() =>
            {
                let factor = other.as_f64().unwrap_or(0.0);
                Ok(scale_interval(*months, *micros, factor))
            }
            _ => match (l.as_f64(), r.as_f64()) {
                (Some(a), Some(b)) => Ok(SqlVal::Float(a * b)),
                _ => Err(SqlError::data_exception("invalid operands for '*'")),
            },
        },
        BinaryOperator::Divide => match (&l, &r) {
            (SqlVal::Int(a), SqlVal::Int(b)) => {
                if *b == 0 {
                    return Err(SqlError::division_by_zero());
                }
                Ok(SqlVal::Int(a / b))
            }
            (SqlVal::Interval { months, micros }, other) if other.as_f64().is_some() => {
                let d = other.as_f64().unwrap_or(0.0);
                if d == 0.0 {
                    return Err(SqlError::division_by_zero());
                }
                Ok(scale_interval(*months, *micros, 1.0 / d))
            }
            _ => match (l.as_f64(), r.as_f64()) {
                (Some(a), Some(b)) => {
                    if b == 0.0 {
                        return Err(SqlError::division_by_zero());
                    }
                    Ok(SqlVal::Float(a / b))
                }
                _ => Err(SqlError::data_exception("invalid operands for '/'")),
            },
        },
        BinaryOperator::Modulo => match (&l, &r) {
            (SqlVal::Int(a), SqlVal::Int(b)) => {
                if *b == 0 {
                    return Err(SqlError::division_by_zero());
                }
                Ok(SqlVal::Int(a % b))
            }
            _ => match (l.as_f64(), r.as_f64()) {
                (Some(a), Some(b)) => {
                    if b == 0.0 {
                        return Err(SqlError::division_by_zero());
                    }
                    Ok(SqlVal::Float(a % b))
                }
                _ => Err(SqlError::data_exception("invalid operands for '%'")),
            },
        },
        BinaryOperator::AtArrow => {
            let (Some(ls), Some(rs)) = (l.to_pg_text(), r.to_pg_text()) else {
                return Ok(SqlVal::Null);
            };
            let lelems = parse_pg_array_text(&ls);
            let relems = parse_pg_array_text(&rs);
            let contains = relems.iter().all(|x| lelems.iter().any(|y| y == x));
            Ok(SqlVal::Bool(contains))
        }
        other => Err(SqlError::feature_not_supported(format!(
            "unsupported binary operator: {other:?}"
        ))),
    }
}

fn eval_scalar_func_vals(
    ctx: &QueryContext<'_>,
    fname: &str,
    vals: &[SqlVal],
) -> Result<SqlVal, SqlError> {
    match fname {
        "current_lsn" => Ok(SqlVal::Int(ctx.lsn as i64)),
        "current_branch" => Ok(SqlVal::Text(ctx.branch_name.to_string())),
        "current_database" => Ok(SqlVal::Text(ctx.db_name.to_string())),
        "current_schema" => Ok(SqlVal::Text("public".into())),
        "pg_is_in_recovery" => Ok(SqlVal::Bool(false)),
        "now"
        | "current_timestamp"
        | "clock_timestamp"
        | "statement_timestamp"
        | "transaction_timestamp" => Ok(SqlVal::Timestamptz(now_pg_micros())),
        "current_date" => {
            let ts = format_pg_micros_timestamptz(now_pg_micros());
            Ok(SqlVal::Text(ts[..10].to_string()))
        }
        "date_trunc" => {
            let Some(unit) = vals.first().and_then(SqlVal::to_pg_text) else {
                return Ok(SqlVal::Null);
            };
            let Some(us) = vals.get(1).and_then(SqlVal::as_timestamptz_micros) else {
                return Ok(SqlVal::Null);
            };
            let trunc_us = pg_date_trunc(&unit, us)?;
            Ok(SqlVal::Timestamptz(trunc_us))
        }
        "md5" => Ok(vals
            .first()
            .and_then(SqlVal::to_pg_text)
            .map_or(SqlVal::Null, |s| SqlVal::Text(md5_hex(s.as_bytes())))),
        "jsonb_build_object" | "json_build_object" => {
            let mut map = serde_json::Map::new();
            for pair in vals.chunks(2) {
                if pair.len() == 2
                    && let Some(k) = pair[0].to_pg_text()
                {
                    let jv = sqlval_to_json(&pair[1]);
                    map.insert(k, jv);
                }
            }
            Ok(SqlVal::Jsonb(serde_json::Value::Object(map)))
        }
        "array_length" | "cardinality" => match vals.first() {
            Some(SqlVal::Array(elems)) => {
                let n = elems.len() as i64;
                Ok(if n == 0 && fname == "array_length" {
                    SqlVal::Null
                } else {
                    SqlVal::Int(n)
                })
            }
            Some(v) => match v.to_pg_text() {
                Some(s) => {
                    let n = parse_pg_array_text(&s).len() as i64;
                    Ok(if n == 0 && fname == "array_length" {
                        SqlVal::Null
                    } else {
                        SqlVal::Int(n)
                    })
                }
                None => Ok(SqlVal::Null),
            },
            None => Ok(SqlVal::Null),
        },
        "version" => Ok(SqlVal::Text("PostgreSQL 15.0 (Alakir Mini-Neon)".into())),
        "coalesce" => {
            for v in vals {
                if !v.is_null() {
                    return Ok(v.clone());
                }
            }
            Ok(SqlVal::Null)
        }
        "nullif" => {
            if vals.len() != 2 {
                return Err(SqlError::syntax("NULLIF requires 2 arguments"));
            }
            if vals[0].cmp_3val(&vals[1]) == Some(Ordering::Equal) {
                Ok(SqlVal::Null)
            } else {
                Ok(vals[0].clone())
            }
        }
        "greatest" => Ok(vals
            .iter()
            .filter(|v| !v.is_null())
            .max()
            .cloned()
            .unwrap_or(SqlVal::Null)),
        "least" => Ok(vals
            .iter()
            .filter(|v| !v.is_null())
            .min()
            .cloned()
            .unwrap_or(SqlVal::Null)),
        "abs" => match vals.first() {
            Some(SqlVal::Null) | None => Ok(SqlVal::Null),
            Some(SqlVal::Int(n)) => Ok(SqlVal::Int(n.abs())),
            Some(SqlVal::Float(f)) => Ok(SqlVal::Float(f.abs())),
            Some(v) => Ok(v.as_f64().map_or(SqlVal::Null, |f| SqlVal::Float(f.abs()))),
        },
        "round" => match vals.first() {
            Some(SqlVal::Null) | None => Ok(SqlVal::Null),
            Some(SqlVal::Int(n)) => Ok(SqlVal::Int(*n)),
            Some(v) => {
                let Some(f) = v.as_f64() else {
                    return Ok(SqlVal::Null);
                };
                let scale = vals.get(1).and_then(SqlVal::as_i64).unwrap_or(0);
                if scale == 0 {
                    Ok(SqlVal::Float(f.round()))
                } else {
                    let fac = 10f64.powi(scale as i32);
                    Ok(SqlVal::Float((f * fac).round() / fac))
                }
            }
        },
        "floor" => match vals.first() {
            Some(SqlVal::Null) | None => Ok(SqlVal::Null),
            Some(SqlVal::Int(n)) => Ok(SqlVal::Int(*n)),
            Some(v) => Ok(v
                .as_f64()
                .map_or(SqlVal::Null, |f| SqlVal::Float(f.floor()))),
        },
        "ceil" | "ceiling" => match vals.first() {
            Some(SqlVal::Null) | None => Ok(SqlVal::Null),
            Some(SqlVal::Int(n)) => Ok(SqlVal::Int(*n)),
            Some(v) => Ok(v.as_f64().map_or(SqlVal::Null, |f| SqlVal::Float(f.ceil()))),
        },
        "sqrt" => match vals.first().and_then(SqlVal::as_f64) {
            Some(f) => Ok(SqlVal::Float(f.sqrt())),
            None => Ok(SqlVal::Null),
        },
        "power" | "pow" => match (
            vals.first().and_then(SqlVal::as_f64),
            vals.get(1).and_then(SqlVal::as_f64),
        ) {
            (Some(a), Some(b)) => Ok(SqlVal::Float(a.powf(b))),
            _ => Ok(SqlVal::Null),
        },
        "lower" => Ok(vals
            .first()
            .and_then(SqlVal::to_pg_text)
            .map_or(SqlVal::Null, |s| SqlVal::Text(s.to_lowercase()))),
        "upper" => Ok(vals
            .first()
            .and_then(SqlVal::to_pg_text)
            .map_or(SqlVal::Null, |s| SqlVal::Text(s.to_uppercase()))),
        "length" | "char_length" | "character_length" => Ok(vals
            .first()
            .and_then(SqlVal::to_pg_text)
            .map_or(SqlVal::Null, |s| SqlVal::Int(s.chars().count() as i64))),
        "concat" => {
            let s: String = vals.iter().filter_map(SqlVal::to_pg_text).collect();
            Ok(SqlVal::Text(s))
        }
        "concat_ws" => {
            let Some(sep) = vals.first().and_then(SqlVal::to_pg_text) else {
                return Ok(SqlVal::Null);
            };
            let s = vals[1..]
                .iter()
                .filter_map(SqlVal::to_pg_text)
                .collect::<Vec<_>>()
                .join(&sep);
            Ok(SqlVal::Text(s))
        }
        "replace" => match (
            vals.first().and_then(SqlVal::to_pg_text),
            vals.get(1).and_then(SqlVal::to_pg_text),
            vals.get(2).and_then(SqlVal::to_pg_text),
        ) {
            (Some(s), Some(from), Some(to)) => Ok(SqlVal::Text(s.replace(&from, &to))),
            _ => Ok(SqlVal::Null),
        },
        "substring" | "substr" => {
            let Some(s) = vals.first().and_then(SqlVal::to_pg_text) else {
                return Ok(SqlVal::Null);
            };
            let Some(start) = vals.get(1).and_then(SqlVal::as_i64) else {
                return Ok(SqlVal::Null);
            };
            let len = vals
                .get(2)
                .and_then(SqlVal::as_i64)
                .map(|n| n.max(0) as usize);
            Ok(SqlVal::Text(pg_substring(&s, start, len)))
        }
        "left" => {
            let Some(s) = vals.first().and_then(SqlVal::to_pg_text) else {
                return Ok(SqlVal::Null);
            };
            let Some(n) = vals.get(1).and_then(SqlVal::as_i64) else {
                return Ok(SqlVal::Null);
            };
            let chars: Vec<char> = s.chars().collect();
            let take = if n >= 0 {
                (n as usize).min(chars.len())
            } else {
                chars.len().saturating_sub(n.unsigned_abs() as usize)
            };
            Ok(SqlVal::Text(chars[..take].iter().collect()))
        }
        "right" => {
            let Some(s) = vals.first().and_then(SqlVal::to_pg_text) else {
                return Ok(SqlVal::Null);
            };
            let Some(n) = vals.get(1).and_then(SqlVal::as_i64) else {
                return Ok(SqlVal::Null);
            };
            let chars: Vec<char> = s.chars().collect();
            let start = if n >= 0 {
                chars.len().saturating_sub(n as usize)
            } else {
                (n.unsigned_abs() as usize).min(chars.len())
            };
            Ok(SqlVal::Text(chars[start..].iter().collect()))
        }
        "trim" | "btrim" => {
            let Some(s) = vals.first().and_then(SqlVal::to_pg_text) else {
                return Ok(SqlVal::Null);
            };
            let pat = vals
                .get(1)
                .and_then(SqlVal::to_pg_text)
                .unwrap_or_else(|| " ".into());
            let cs: Vec<char> = pat.chars().collect();
            Ok(SqlVal::Text(s.trim_matches(cs.as_slice()).to_string()))
        }
        "ltrim" => {
            let Some(s) = vals.first().and_then(SqlVal::to_pg_text) else {
                return Ok(SqlVal::Null);
            };
            let pat = vals
                .get(1)
                .and_then(SqlVal::to_pg_text)
                .unwrap_or_else(|| " ".into());
            let cs: Vec<char> = pat.chars().collect();
            Ok(SqlVal::Text(
                s.trim_start_matches(cs.as_slice()).to_string(),
            ))
        }
        "rtrim" => {
            let Some(s) = vals.first().and_then(SqlVal::to_pg_text) else {
                return Ok(SqlVal::Null);
            };
            let pat = vals
                .get(1)
                .and_then(SqlVal::to_pg_text)
                .unwrap_or_else(|| " ".into());
            let cs: Vec<char> = pat.chars().collect();
            Ok(SqlVal::Text(s.trim_end_matches(cs.as_slice()).to_string()))
        }
        "strpos" => match (
            vals.first().and_then(SqlVal::to_pg_text),
            vals.get(1).and_then(SqlVal::to_pg_text),
        ) {
            (Some(s), Some(sub)) => {
                let pos = s.find(&sub).map_or(0, |b| s[..b].chars().count() + 1);
                Ok(SqlVal::Int(pos as i64))
            }
            _ => Ok(SqlVal::Null),
        },
        "split_part" => match (
            vals.first().and_then(SqlVal::to_pg_text),
            vals.get(1).and_then(SqlVal::to_pg_text),
            vals.get(2).and_then(SqlVal::as_i64),
        ) {
            (Some(s), Some(delim), Some(field)) => {
                if field == 0 {
                    return Err(SqlError::data_exception("field position must not be zero"));
                }
                let parts: Vec<&str> = if delim.is_empty() {
                    vec![s.as_str()]
                } else {
                    s.split(&delim).collect()
                };
                let picked = if field > 0 {
                    parts.get((field - 1) as usize).copied().unwrap_or("")
                } else {
                    let from_end = field.unsigned_abs() as usize;
                    if from_end <= parts.len() {
                        parts[parts.len() - from_end]
                    } else {
                        ""
                    }
                };
                Ok(SqlVal::Text(picked.to_string()))
            }
            _ => Ok(SqlVal::Null),
        },
        "reverse" => Ok(vals
            .first()
            .and_then(SqlVal::to_pg_text)
            .map_or(SqlVal::Null, |s| SqlVal::Text(s.chars().rev().collect()))),
        "repeat" => match (
            vals.first().and_then(SqlVal::to_pg_text),
            vals.get(1).and_then(SqlVal::as_i64),
        ) {
            (Some(s), Some(n)) => Ok(SqlVal::Text(s.repeat(n.clamp(0, 10_000) as usize))),
            _ => Ok(SqlVal::Null),
        },
        "mod" => match (
            vals.first().and_then(SqlVal::as_i64),
            vals.get(1).and_then(SqlVal::as_i64),
        ) {
            (Some(_), Some(0)) => Err(SqlError::division_by_zero()),
            (Some(a), Some(b)) => Ok(SqlVal::Int(a % b)),
            _ => Ok(SqlVal::Null),
        },
        "sign" => match vals.first() {
            Some(SqlVal::Null) | None => Ok(SqlVal::Null),
            Some(SqlVal::Int(n)) => Ok(SqlVal::Int(n.signum())),
            Some(v) => Ok(v.as_f64().map_or(SqlVal::Null, |f| {
                SqlVal::Float(if f > 0.0 {
                    1.0
                } else if f < 0.0 {
                    -1.0
                } else {
                    0.0
                })
            })),
        },
        "trunc" => match vals.first() {
            Some(SqlVal::Null) | None => Ok(SqlVal::Null),
            Some(SqlVal::Int(n)) => Ok(SqlVal::Int(*n)),
            Some(v) => Ok(v
                .as_f64()
                .map_or(SqlVal::Null, |f| SqlVal::Float(f.trunc()))),
        },
        "pg_typeof" => match vals.first() {
            Some(SqlVal::Int(_)) => Ok(SqlVal::Text("bigint".into())),
            Some(SqlVal::Float(_)) => Ok(SqlVal::Text("double precision".into())),
            Some(SqlVal::Bool(_)) => Ok(SqlVal::Text("boolean".into())),
            Some(SqlVal::Text(_)) => Ok(SqlVal::Text("text".into())),
            Some(SqlVal::Timestamptz(_)) => Ok(SqlVal::Text("timestamp with time zone".into())),
            Some(SqlVal::Interval { .. }) => Ok(SqlVal::Text("interval".into())),
            Some(SqlVal::Array(_)) => Ok(SqlVal::Text("text[]".into())),
            Some(SqlVal::Jsonb(_)) => Ok(SqlVal::Text("jsonb".into())),
            Some(SqlVal::Null) | None => Ok(SqlVal::Text("unknown".into())),
        },
        other => Err(SqlError::feature_not_supported(format!(
            "unsupported function: {other}()"
        ))),
    }
}

fn pg_substring(s: &str, start_1: i64, len: Option<usize>) -> String {
    let chars: Vec<char> = s.chars().collect();
    let idx = if start_1 <= 1 {
        0usize
    } else {
        ((start_1 - 1) as usize).min(chars.len())
    };
    let end = match len {
        Some(l) => {
            let adj = if start_1 < 1 {
                l.saturating_sub((1 - start_1) as usize)
            } else {
                l
            };
            (idx + adj).min(chars.len())
        }
        None => chars.len(),
    };
    chars[idx..end].iter().collect()
}

fn sql_like(text: &str, pattern: &str, escape: char, case_insensitive: bool) -> bool {
    let t: Vec<char> = if case_insensitive {
        text.to_lowercase().chars().collect()
    } else {
        text.chars().collect()
    };
    let p_raw: Vec<char> = if case_insensitive {
        pattern.to_lowercase().chars().collect()
    } else {
        pattern.chars().collect()
    };
    #[derive(Clone, Copy)]
    enum Tok {
        Any,
        One,
        Lit(char),
    }
    let mut toks = Vec::with_capacity(p_raw.len());
    let mut i = 0;
    while i < p_raw.len() {
        let c = p_raw[i];
        if c == escape && i + 1 < p_raw.len() {
            toks.push(Tok::Lit(p_raw[i + 1]));
            i += 2;
        } else if c == '%' {
            toks.push(Tok::Any);
            i += 1;
        } else if c == '_' {
            toks.push(Tok::One);
            i += 1;
        } else {
            toks.push(Tok::Lit(c));
            i += 1;
        }
    }
    let n = t.len();
    let m = toks.len();
    let mut prev = vec![false; n + 1];
    prev[0] = true;
    for tok in toks {
        let mut cur = vec![false; n + 1];
        match tok {
            Tok::Any => {
                let mut any_so_far = false;
                for j in 0..=n {
                    if prev[j] {
                        any_so_far = true;
                    }
                    cur[j] = any_so_far;
                }
            }
            Tok::One => {
                cur[1..=n].copy_from_slice(&prev[..n]);
            }
            Tok::Lit(ch) => {
                for j in 1..=n {
                    cur[j] = prev[j - 1] && t[j - 1] == ch;
                }
            }
        }
        prev = cur;
        let _ = m;
    }
    prev[n]
}

fn func_arg_exprs(args: &FunctionArguments) -> Vec<&Expr> {
    match args {
        FunctionArguments::List(l) => l
            .args
            .iter()
            .filter_map(|a| extract_func_arg_expr(a).ok())
            .collect(),
        _ => Vec::new(),
    }
}

fn extract_func_arg_expr(arg: &FunctionArg) -> Result<&Expr, SqlError> {
    match arg {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
        | FunctionArg::Named {
            arg: FunctionArgExpr::Expr(e),
            ..
        }
        | FunctionArg::ExprNamed {
            arg: FunctionArgExpr::Expr(e),
            ..
        } => Ok(e),
        _ => Err(SqlError::syntax("expected scalar expression argument")),
    }
}

pub fn default_expr_name(expr: &Expr) -> String {
    match expr {
        Expr::Identifier(id) => ident_lower(id),
        Expr::CompoundIdentifier(parts) => parts
            .last()
            .map(ident_lower)
            .unwrap_or_else(|| "?column?".into()),
        Expr::Function(f) => obj_name_last(&f.name),
        _ => "?column?".to_string(),
    }
}

/// PostgreSQL epoch (`2000-01-01 00:00:00 UTC`) minus Unix epoch (`1970-01-01 00:00:00 UTC`) in seconds.
pub const PG_EPOCH_UNIX_SECS: i64 = 946_684_800;

/// Current UTC wall-clock time as PostgreSQL microseconds since `2000-01-01 00:00:00 UTC`.
pub fn now_pg_micros() -> i64 {
    let dur = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let unix_secs = dur.as_secs() as i64;
    let micros = dur.subsec_micros() as i64;
    (unix_secs - PG_EPOCH_UNIX_SECS) * 1_000_000 + micros
}

/// Convert PG microseconds since `2000-01-01 00:00:00 UTC` into `(year, month, day, hour, min, sec, micros)`.
fn pg_micros_to_civil(pg_us: i64) -> (i64, i64, i64, i64, i64, i64, i64) {
    let unix_secs = pg_us.div_euclid(1_000_000) + PG_EPOCH_UNIX_SECS;
    let micros = pg_us.rem_euclid(1_000_000);
    let days = unix_secs.div_euclid(86_400);
    let rem = unix_secs.rem_euclid(86_400);
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as i64;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as i64;
    let year = if m <= 2 { y + 1 } else { y };
    (year, m, d, hour, min, sec, micros)
}

fn civil_to_pg_micros(y: i64, m: i64, d: i64, hh: i64, mm: i64, ss: i64, micros: i64) -> i64 {
    let y_adj = if m <= 2 { y - 1 } else { y };
    let era = if y_adj >= 0 { y_adj } else { y_adj - 399 } / 400;
    let yoe = (y_adj - era * 400) as u64;
    let mp = (if m > 2 { m - 3 } else { m + 9 }) as u64;
    let doy = (153 * mp + 2) / 5 + (d as u64).saturating_sub(1);
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let unix_days = era * 146_097 + (doe as i64) - 719_468;
    let unix_secs = unix_days * 86_400 + hh * 3600 + mm * 60 + ss;
    (unix_secs - PG_EPOCH_UNIX_SECS) * 1_000_000 + micros
}

/// Format PostgreSQL microseconds since `2000-01-01 00:00:00 UTC` as `YYYY-MM-DD HH:MM:SS.ffffff+00`.
pub fn format_pg_micros_timestamptz(pg_us: i64) -> String {
    let (year, m, d, hour, min, sec, micros) = pg_micros_to_civil(pg_us);
    format!("{year:04}-{m:02}-{d:02} {hour:02}:{min:02}:{sec:02}.{micros:06}+00")
}

/// Parse PostgreSQL / ISO-8601 timestamp text (`YYYY-MM-DD[ T]HH:MM:SS[.ffffff][Z|+HH[:MM]|-HH[:MM]]`
/// or `YYYY-MM-DD`) into PG microseconds since `2000-01-01 00:00:00 UTC`.
pub fn parse_pg_timestamptz_to_pg_micros(s: &str) -> Option<i64> {
    let s = s.trim();
    if s.len() < 10 {
        return None;
    }
    let b = s.as_bytes();
    if b.get(4) != Some(&b'-') || b.get(7) != Some(&b'-') {
        return None;
    }
    let y: i64 = s.get(0..4)?.parse().ok()?;
    let m: i64 = s.get(5..7)?.parse().ok()?;
    let d: i64 = s.get(8..10)?.parse().ok()?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    if s.len() == 10 {
        return Some(civil_to_pg_micros(y, m, d, 0, 0, 0, 0));
    }
    if s.len() < 19 {
        return None;
    }
    let sep = b[10];
    if sep != b' ' && sep != b'T' && sep != b't' {
        return None;
    }
    let hh: i64 = s.get(11..13)?.parse().ok()?;
    let mm: i64 = s.get(14..16)?.parse().ok()?;
    let ss: i64 = s.get(17..19)?.parse().ok()?;
    let mut rest = &s[19..];
    let mut micros: i64 = 0;
    if let Some(frac_rest) = rest.strip_prefix('.') {
        let frac_len = frac_rest.bytes().take_while(|c| c.is_ascii_digit()).count();
        if frac_len > 0 {
            let digits = &frac_rest[..frac_len];
            let padded = format!("{digits:0<6}");
            micros = padded[..6].parse().unwrap_or(0);
        }
        rest = &frac_rest[frac_len..];
    }
    let rest = rest.trim();
    let mut tz_offset_secs: i64 = 0;
    if let Some(sign) = rest.chars().next()
        && (sign == '+' || sign == '-')
    {
        let tz = &rest[1..];
        let (tz_h, tz_m) = if let Some((h, m)) = tz.split_once(':') {
            (h.parse::<i64>().unwrap_or(0), m.parse::<i64>().unwrap_or(0))
        } else if tz.len() >= 4 {
            (
                tz[..2].parse::<i64>().unwrap_or(0),
                tz[2..4].parse::<i64>().unwrap_or(0),
            )
        } else {
            (tz.parse::<i64>().unwrap_or(0), 0)
        };
        tz_offset_secs = (tz_h * 3600 + tz_m * 60) * if sign == '-' { -1 } else { 1 };
    }
    let base = civil_to_pg_micros(y, m, d, hh, mm, ss, micros);
    Some(base - tz_offset_secs * 1_000_000)
}

fn days_in_month(y: i64, m: i64) -> i64 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0) {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

fn add_interval_to_timestamptz(pg_us: i64, months: i32, micros: i64) -> i64 {
    if months == 0 {
        return pg_us.saturating_add(micros);
    }
    let (y, m, d, hh, mm, ss, us) = pg_micros_to_civil(pg_us);
    let total_m = (y * 12 + (m - 1)) + (months as i64);
    let ny = total_m.div_euclid(12);
    let nm = total_m.rem_euclid(12) + 1;
    let nd = d.min(days_in_month(ny, nm));
    civil_to_pg_micros(ny, nm, nd, hh, mm, ss, us).saturating_add(micros)
}

fn scale_interval(months: i32, micros: i64, factor: f64) -> SqlVal {
    let fm = (months as f64) * factor;
    let whole_m = fm.trunc() as i32;
    let rem_m_micros = ((fm - fm.trunc()) * 30.0 * 86_400_000_000.0).round() as i64;
    let scaled_u = ((micros as f64) * factor).round() as i64;
    SqlVal::Interval {
        months: whole_m,
        micros: scaled_u.saturating_add(rem_m_micros),
    }
}

fn parse_pg_interval(s: &str) -> Option<(i32, i64)> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return None;
    }
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    let mut months: f64 = 0.0;
    let mut micros: f64 = 0.0;
    let mut parsed_any = false;
    let mut i = 0;
    while i < tokens.len() {
        let tok = tokens[i];
        // Handle `HH:MM:SS[.fff]` or `-HH:MM:SS`
        if tok.contains(':') {
            let neg = tok.starts_with('-');
            let body = tok.trim_start_matches(['+', '-']);
            let parts: Vec<&str> = body.split(':').collect();
            if parts.len() >= 2 {
                let h: f64 = parts[0].parse().ok()?;
                let m: f64 = parts[1].parse().ok()?;
                let sec: f64 = parts.get(2).and_then(|p| p.parse().ok()).unwrap_or(0.0);
                let sign = if neg { -1.0 } else { 1.0 };
                micros += sign * (h * 3600.0 + m * 60.0 + sec) * 1_000_000.0;
                parsed_any = true;
                i += 1;
                continue;
            }
        }
        if let Ok(num) = tok.parse::<f64>() {
            parsed_any = true;
            if let Some(unit_raw) = tokens.get(i + 1) {
                let unit = unit_raw.trim_end_matches(',').to_ascii_lowercase();
                let consumed_unit = match unit.as_str() {
                    "y" | "yr" | "yrs" | "year" | "years" => {
                        months += num * 12.0;
                        true
                    }
                    "mon" | "mons" | "month" | "months" => {
                        months += num;
                        true
                    }
                    "w" | "wk" | "wks" | "week" | "weeks" => {
                        micros += num * 7.0 * 86_400_000_000.0;
                        true
                    }
                    "d" | "day" | "days" => {
                        micros += num * 86_400_000_000.0;
                        true
                    }
                    "h" | "hr" | "hrs" | "hour" | "hours" => {
                        micros += num * 3_600_000_000.0;
                        true
                    }
                    "m" | "min" | "mins" | "minute" | "minutes" => {
                        micros += num * 60_000_000.0;
                        true
                    }
                    "s" | "sec" | "secs" | "second" | "seconds" => {
                        micros += num * 1_000_000.0;
                        true
                    }
                    "ms" | "msec" | "msecs" | "millisecond" | "milliseconds" => {
                        micros += num * 1_000.0;
                        true
                    }
                    "us" | "usec" | "usecs" | "microsecond" | "microseconds" => {
                        micros += num;
                        true
                    }
                    _ => {
                        micros += num * 1_000_000.0;
                        false
                    }
                };
                i += if consumed_unit { 2 } else { 1 };
                continue;
            } else {
                micros += num * 1_000_000.0;
                i += 1;
                continue;
            }
        }
        return None;
    }
    if !parsed_any {
        return None;
    }
    let whole_m = months.trunc() as i32;
    let rem_m_us = (months - months.trunc()) * 30.0 * 86_400_000_000.0;
    Some((whole_m, (micros + rem_m_us).round() as i64))
}

fn format_pg_interval(months: i32, micros: i64) -> String {
    let mut parts = Vec::new();
    let years = months / 12;
    let rem_m = months % 12;
    if years != 0 {
        parts.push(format!(
            "{years} {}",
            if years.abs() == 1 { "year" } else { "years" }
        ));
    }
    if rem_m != 0 {
        parts.push(format!(
            "{rem_m} {}",
            if rem_m.abs() == 1 { "mon" } else { "mons" }
        ));
    }
    let days = micros / 86_400_000_000;
    let rem_us = micros % 86_400_000_000;
    if days != 0 {
        parts.push(format!(
            "{days} {}",
            if days.abs() == 1 { "day" } else { "days" }
        ));
    }
    if rem_us != 0 || parts.is_empty() {
        let sign = if rem_us < 0 { "-" } else { "" };
        let abs = rem_us.unsigned_abs();
        let h = abs / 3_600_000_000;
        let m = (abs % 3_600_000_000) / 60_000_000;
        let s = (abs % 60_000_000) / 1_000_000;
        let frac = abs % 1_000_000;
        if frac == 0 {
            parts.push(format!("{sign}{h:02}:{m:02}:{s:02}"));
        } else {
            parts.push(format!("{sign}{h:02}:{m:02}:{s:02}.{frac:06}"));
        }
    }
    parts.join(" ")
}

fn eval_make_interval(
    ctx: &QueryContext<'_>,
    args: &FunctionArguments,
    scope: &RowScope<'_>,
) -> Result<SqlVal, SqlError> {
    let mut years = 0i64;
    let mut months = 0i64;
    let mut weeks = 0i64;
    let mut days = 0i64;
    let mut hours = 0i64;
    let mut mins = 0i64;
    let mut secs = 0.0f64;

    if let FunctionArguments::List(l) = args {
        for (pos, arg) in l.args.iter().enumerate() {
            match arg {
                FunctionArg::Named { name, arg, .. } => {
                    let FunctionArgExpr::Expr(e) = arg else {
                        continue;
                    };
                    let v = eval_expr(ctx, e, scope)?;
                    if v.is_null() {
                        return Ok(SqlVal::Null);
                    }
                    match ident_lower(name).as_str() {
                        "years" => years = v.as_i64().unwrap_or(0),
                        "months" => months = v.as_i64().unwrap_or(0),
                        "weeks" => weeks = v.as_i64().unwrap_or(0),
                        "days" => days = v.as_i64().unwrap_or(0),
                        "hours" => hours = v.as_i64().unwrap_or(0),
                        "mins" => mins = v.as_i64().unwrap_or(0),
                        "secs" => secs = v.as_f64().unwrap_or(0.0),
                        other => {
                            return Err(SqlError::syntax(format!(
                                "unknown make_interval parameter: {other}"
                            )));
                        }
                    }
                }
                FunctionArg::ExprNamed { name, arg, .. } => {
                    let FunctionArgExpr::Expr(e) = arg else {
                        continue;
                    };
                    let v = eval_expr(ctx, e, scope)?;
                    if v.is_null() {
                        return Ok(SqlVal::Null);
                    }
                    let pname = match name {
                        Expr::Identifier(id) => ident_lower(id),
                        other => other.to_string().trim_matches('"').to_ascii_lowercase(),
                    };
                    match pname.as_str() {
                        "years" => years = v.as_i64().unwrap_or(0),
                        "months" => months = v.as_i64().unwrap_or(0),
                        "weeks" => weeks = v.as_i64().unwrap_or(0),
                        "days" => days = v.as_i64().unwrap_or(0),
                        "hours" => hours = v.as_i64().unwrap_or(0),
                        "mins" => mins = v.as_i64().unwrap_or(0),
                        "secs" => secs = v.as_f64().unwrap_or(0.0),
                        other => {
                            return Err(SqlError::syntax(format!(
                                "unknown make_interval parameter: {other}"
                            )));
                        }
                    }
                }
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => {
                    let v = eval_expr(ctx, e, scope)?;
                    if v.is_null() {
                        return Ok(SqlVal::Null);
                    }
                    match pos {
                        0 => years = v.as_i64().unwrap_or(0),
                        1 => months = v.as_i64().unwrap_or(0),
                        2 => weeks = v.as_i64().unwrap_or(0),
                        3 => days = v.as_i64().unwrap_or(0),
                        4 => hours = v.as_i64().unwrap_or(0),
                        5 => mins = v.as_i64().unwrap_or(0),
                        6 => secs = v.as_f64().unwrap_or(0.0),
                        _ => {}
                    }
                }
                _ => {}
            }
        }
    }
    let total_months = (years * 12 + months) as i32;
    let total_micros = (weeks * 7 + days) * 86_400_000_000
        + hours * 3_600_000_000
        + mins * 60_000_000
        + (secs * 1_000_000.0).round() as i64;
    Ok(SqlVal::Interval {
        months: total_months,
        micros: total_micros,
    })
}

fn eval_generate_series(
    ctx: &QueryContext<'_>,
    arg_es: &[&Expr],
    scope: &RowScope<'_>,
) -> Result<Vec<SqlVal>, SqlError> {
    if arg_es.len() < 2 {
        return Err(SqlError::syntax(
            "generate_series() requires at least 2 arguments",
        ));
    }
    let start = eval_expr(ctx, arg_es[0], scope)?;
    let stop = eval_expr(ctx, arg_es[1], scope)?;
    if start.is_null() || stop.is_null() {
        return Ok(Vec::new());
    }
    let step = match arg_es.get(2) {
        Some(se) => {
            let sv = eval_expr(ctx, se, scope)?;
            if sv.is_null() {
                return Ok(Vec::new());
            }
            Some(sv)
        }
        None => None,
    };

    // Timestamp series: `generate_series(start_ts, stop_ts, step_interval)`
    if matches!(start, SqlVal::Timestamptz(_))
        || step
            .as_ref()
            .is_some_and(|s| matches!(s, SqlVal::Interval { .. }))
    {
        let (Some(s_us), Some(e_us)) =
            (start.as_timestamptz_micros(), stop.as_timestamptz_micros())
        else {
            return Err(SqlError::data_exception(
                "generate_series() timestamp arguments could not be parsed",
            ));
        };
        let (months, micros) = step.as_ref().and_then(SqlVal::as_interval).ok_or_else(|| {
            SqlError::data_exception("generate_series() timestamp requires interval step")
        })?;
        if months == 0 && micros == 0 {
            return Err(SqlError::data_exception("step size cannot equal zero"));
        }
        let forward = months > 0 || (months == 0 && micros > 0);
        let mut out = Vec::new();
        let mut cur = s_us;
        while out.len() < 100_000 && (if forward { cur <= e_us } else { cur >= e_us }) {
            out.push(SqlVal::Timestamptz(cur));
            let next = add_interval_to_timestamptz(cur, months, micros);
            if next == cur {
                break;
            }
            cur = next;
        }
        return Ok(out);
    }

    // Integer series: `generate_series(start_int, stop_int [, step_int])`
    let (Some(s_i), Some(e_i)) = (start.as_i64(), stop.as_i64()) else {
        return Err(SqlError::data_exception(
            "generate_series() requires integer or timestamp arguments",
        ));
    };
    let step_i = step.as_ref().and_then(SqlVal::as_i64).unwrap_or(1);
    if step_i == 0 {
        return Err(SqlError::data_exception("step size cannot equal zero"));
    }
    let mut out = Vec::new();
    let mut cur = s_i;
    while out.len() < 100_000 && (if step_i > 0 { cur <= e_i } else { cur >= e_i }) {
        out.push(SqlVal::Int(cur));
        match cur.checked_add(step_i) {
            Some(n) => cur = n,
            None => break,
        }
    }
    Ok(out)
}

fn pg_date_trunc(unit: &str, pg_us: i64) -> Result<i64, SqlError> {
    let (y, m, d, hh, mm, ss, _) = pg_micros_to_civil(pg_us);
    match unit.trim().to_ascii_lowercase().as_str() {
        "microseconds" | "microsecond" => Ok(pg_us),
        "milliseconds" | "millisecond" => Ok(pg_us.div_euclid(1_000) * 1_000),
        "second" | "seconds" => Ok(civil_to_pg_micros(y, m, d, hh, mm, ss, 0)),
        "minute" | "minutes" => Ok(civil_to_pg_micros(y, m, d, hh, mm, 0, 0)),
        "hour" | "hours" => Ok(civil_to_pg_micros(y, m, d, hh, 0, 0, 0)),
        "day" | "days" => Ok(civil_to_pg_micros(y, m, d, 0, 0, 0, 0)),
        "week" | "weeks" => {
            let day_start = civil_to_pg_micros(y, m, d, 0, 0, 0, 0);
            let unix_days =
                (day_start.div_euclid(1_000_000) + PG_EPOCH_UNIX_SECS).div_euclid(86_400);
            // 1970-01-01 was Thursday (ISO dow = 4, Monday = 0 offset => (unix_days + 3) % 7)
            let days_since_mon = (unix_days + 3).rem_euclid(7);
            Ok(day_start - days_since_mon * 86_400_000_000)
        }
        "month" | "months" => Ok(civil_to_pg_micros(y, m, 1, 0, 0, 0, 0)),
        "quarter" | "quarters" => {
            let qm = ((m - 1) / 3) * 3 + 1;
            Ok(civil_to_pg_micros(y, qm, 1, 0, 0, 0, 0))
        }
        "year" | "years" => Ok(civil_to_pg_micros(y, 1, 1, 0, 0, 0, 0)),
        other => Err(SqlError::data_exception(format!(
            "timestamp units \"{other}\" not recognized"
        ))),
    }
}

fn eval_extract(field: &ast::DateTimeField, val: SqlVal) -> Result<SqlVal, SqlError> {
    if val.is_null() {
        return Ok(SqlVal::Null);
    }
    if let SqlVal::Interval { months, micros } = val {
        let total_secs = (months as f64) * 30.0 * 86_400.0 + (micros as f64) / 1_000_000.0;
        let out = match field {
            ast::DateTimeField::Epoch => SqlVal::Float(total_secs),
            ast::DateTimeField::Year | ast::DateTimeField::Years => {
                SqlVal::Int((months / 12) as i64)
            }
            ast::DateTimeField::Month | ast::DateTimeField::Months => {
                SqlVal::Int((months % 12) as i64)
            }
            ast::DateTimeField::Day | ast::DateTimeField::Days => {
                SqlVal::Int(micros / 86_400_000_000)
            }
            ast::DateTimeField::Hour | ast::DateTimeField::Hours => {
                SqlVal::Int((micros % 86_400_000_000) / 3_600_000_000)
            }
            ast::DateTimeField::Minute | ast::DateTimeField::Minutes => {
                SqlVal::Int((micros % 3_600_000_000) / 60_000_000)
            }
            ast::DateTimeField::Second | ast::DateTimeField::Seconds => {
                SqlVal::Float(((micros % 60_000_000) as f64) / 1_000_000.0)
            }
            other => {
                return Err(SqlError::feature_not_supported(format!(
                    "unsupported EXTRACT field for interval: {other}"
                )));
            }
        };
        return Ok(out);
    }
    let Some(pg_us) = val.as_timestamptz_micros() else {
        return Err(SqlError::data_exception(format!(
            "cannot EXTRACT from value: {val:?}"
        )));
    };
    let (y, m, d, hh, mm, ss, us) = pg_micros_to_civil(pg_us);
    let unix_secs_f = (pg_us as f64) / 1_000_000.0 + (PG_EPOCH_UNIX_SECS as f64);
    let unix_days = (pg_us.div_euclid(1_000_000) + PG_EPOCH_UNIX_SECS).div_euclid(86_400);
    let dow = (unix_days + 4).rem_euclid(7); // 0 = Sunday .. 6 = Saturday
    let out = match field {
        ast::DateTimeField::Epoch => SqlVal::Float(unix_secs_f),
        ast::DateTimeField::Year | ast::DateTimeField::Years => SqlVal::Int(y),
        ast::DateTimeField::Month | ast::DateTimeField::Months => SqlVal::Int(m),
        ast::DateTimeField::Day | ast::DateTimeField::Days => SqlVal::Int(d),
        ast::DateTimeField::Hour | ast::DateTimeField::Hours => SqlVal::Int(hh),
        ast::DateTimeField::Minute | ast::DateTimeField::Minutes => SqlVal::Int(mm),
        ast::DateTimeField::Second | ast::DateTimeField::Seconds => {
            SqlVal::Float(ss as f64 + (us as f64) / 1_000_000.0)
        }
        ast::DateTimeField::Milliseconds | ast::DateTimeField::Millisecond => {
            SqlVal::Float(ss as f64 * 1_000.0 + (us as f64) / 1_000.0)
        }
        ast::DateTimeField::Microseconds | ast::DateTimeField::Microsecond => {
            SqlVal::Int(ss * 1_000_000 + us)
        }
        ast::DateTimeField::Dow => SqlVal::Int(dow),
        ast::DateTimeField::Isodow => SqlVal::Int(if dow == 0 { 7 } else { dow }),
        ast::DateTimeField::Quarter => SqlVal::Int((m - 1) / 3 + 1),
        ast::DateTimeField::Doy => {
            let jan1 = civil_to_pg_micros(y, 1, 1, 0, 0, 0, 0);
            SqlVal::Int((pg_us - jan1).div_euclid(86_400_000_000) + 1)
        }
        other => {
            return Err(SqlError::feature_not_supported(format!(
                "unsupported EXTRACT field: {other}"
            )));
        }
    };
    Ok(out)
}

fn sqlval_to_json(val: &SqlVal) -> serde_json::Value {
    match val {
        SqlVal::Null => serde_json::Value::Null,
        SqlVal::Bool(b) => serde_json::Value::Bool(*b),
        SqlVal::Int(n) => serde_json::Value::Number((*n).into()),
        SqlVal::Float(f) => serde_json::Number::from_f64(*f)
            .map_or(serde_json::Value::Null, serde_json::Value::Number),
        SqlVal::Jsonb(v) => v.clone(),
        SqlVal::Array(es) => serde_json::Value::Array(es.iter().map(sqlval_to_json).collect()),
        SqlVal::Timestamptz(us) => serde_json::Value::String(format_pg_micros_timestamptz(*us)),
        SqlVal::Interval { months, micros } => {
            serde_json::Value::String(format_pg_interval(*months, *micros))
        }
        SqlVal::Text(s) => serde_json::from_str::<serde_json::Value>(s)
            .unwrap_or_else(|_| serde_json::Value::String(s.clone())),
    }
}

/// Canonical PostgreSQL `jsonb` text formatting (`{"key": 1, "other": [1, 2]}`).
pub fn format_pg_jsonb(val: &serde_json::Value) -> String {
    fn write_val(v: &serde_json::Value, out: &mut String) {
        match v {
            serde_json::Value::Null => out.push_str("null"),
            serde_json::Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            serde_json::Value::Number(n) => out.push_str(&n.to_string()),
            serde_json::Value::String(s) => {
                if let Ok(enc) = serde_json::to_string(s) {
                    out.push_str(&enc);
                }
            }
            serde_json::Value::Array(arr) => {
                out.push('[');
                for (i, item) in arr.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    write_val(item, out);
                }
                out.push(']');
            }
            serde_json::Value::Object(map) => {
                out.push('{');
                for (i, (k, item)) in map.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    if let Ok(enc_k) = serde_json::to_string(k) {
                        out.push_str(&enc_k);
                    }
                    out.push_str(": ");
                    write_val(item, out);
                }
                out.push('}');
            }
        }
    }
    let mut out = String::new();
    write_val(val, &mut out);
    out
}

/// Pure-Rust RFC 1321 MD5 returning lowercase 32-char hex string (zero extra dependencies).
fn md5_hex(input: &[u8]) -> String {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];
    let mut msg = input.to_vec();
    let bit_len = (input.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());

    let (mut a0, mut b0, mut c0, mut d0) = (
        0x6745_2301u32,
        0xefcd_ab89u32,
        0x98ba_dcfeu32,
        0x1032_5476u32,
    );
    for chunk in msg.as_chunks::<64>().0 {
        let mut m = [0u32; 16];
        for (i, w) in m.iter_mut().enumerate() {
            *w = u32::from_le_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | (!b & d), i),
                16..=31 => ((d & b) | (!d & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | !d), (7 * i) % 16),
            };
            let tmp = d;
            d = c;
            c = b;
            let sum = a.wrapping_add(f).wrapping_add(K[i]).wrapping_add(m[g]);
            b = b.wrapping_add(sum.rotate_left(S[i]));
            a = tmp;
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }
    let mut digest = [0u8; 16];
    digest[0..4].copy_from_slice(&a0.to_le_bytes());
    digest[4..8].copy_from_slice(&b0.to_le_bytes());
    digest[8..12].copy_from_slice(&c0.to_le_bytes());
    digest[12..16].copy_from_slice(&d0.to_le_bytes());
    let mut out = String::with_capacity(32);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Parse a PostgreSQL text array literal (`{a,b,"c,d"}` or `{}`) into elements.
fn parse_pg_array_text(s: &str) -> Vec<String> {
    let trimmed = s.trim();
    let inner = trimmed
        .strip_prefix('{')
        .and_then(|x| x.strip_suffix('}'))
        .unwrap_or(trimmed);
    if inner.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_quote = false;
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if in_quote {
            if c == '\\' {
                if let Some(n) = chars.next() {
                    cur.push(n);
                }
            } else if c == '"' {
                in_quote = false;
            } else {
                cur.push(c);
            }
        } else if c == '"' {
            in_quote = true;
        } else if c == ',' {
            out.push(std::mem::take(&mut cur));
        } else {
            cur.push(c);
        }
    }
    out.push(cur);
    out
}

fn format_pg_array_text(elems: &[String]) -> String {
    let mut out = String::from("{");
    for (i, e) in elems.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        if e.is_empty() || e.contains([',', '"', '\\', '{', '}', ' ']) {
            out.push('"');
            out.push_str(&e.replace('\\', "\\\\").replace('"', "\\\""));
            out.push('"');
        } else {
            out.push_str(e);
        }
    }
    out.push('}');
    out
}

/// Inspect a `WHERE` expression for an exact constant equality lookup on any PK or UNIQUE key
/// set of `meta` (e.g. `WHERE id = 42` or `WHERE url_canonical = '...'`).
/// Returns `(constraint_suffix, key_cols, coerced_key_tuple)` if a full non-null key matches.
pub fn extract_unique_eq_lookup(
    meta: &TableMeta,
    qual: &str,
    selection: &Expr,
) -> Option<(String, Vec<String>, Vec<SqlVal>)> {
    let key_sets = meta.all_unique_key_sets();
    if key_sets.is_empty() {
        return None;
    }
    let mut conjuncts = Vec::new();
    split_and_conjuncts(selection, &mut conjuncts);

    let mut eq_consts: BTreeMap<String, SqlVal> = BTreeMap::new();
    let dummy_cat = Catalog::default();
    let empty_ctx = QueryContext {
        db_name: "",
        branch_name: "",
        lsn: 0,
        catalog: &dummy_cat,
        table_rows: BTreeMap::new(),
        alias_rows: BTreeMap::new(),
        ctes: BTreeMap::new(),
    };
    let empty_scope = RowScope::empty(None);

    let extract_col = |e: &Expr| -> Option<String> {
        let inner = match e {
            Expr::Nested(x) => x.as_ref(),
            other => other,
        };
        match inner {
            Expr::Identifier(id) => {
                let c = ident_lower(id);
                meta.columns.contains(&c).then_some(c)
            }
            Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                let q = ident_lower(&parts[parts.len() - 2]);
                let c = ident_lower(&parts[parts.len() - 1]);
                (q == qual && meta.columns.contains(&c)).then_some(c)
            }
            _ => None,
        }
    };

    let eval_const = |e: &Expr| -> Option<SqlVal> {
        if expr_contains_subquery(e) {
            return None;
        }
        let mut refs = Vec::new();
        collect_col_refs(e, &mut refs);
        if !refs.is_empty() {
            return None;
        }
        eval_expr(&empty_ctx, e, &empty_scope)
            .ok()
            .filter(|v| !v.is_null())
    };

    for c in conjuncts {
        let inner = match c {
            Expr::Nested(x) => x.as_ref(),
            other => other,
        };
        let Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = inner
        else {
            continue;
        };
        if let Some(col) = extract_col(left)
            && let Some(val) = eval_const(right)
        {
            eq_consts.insert(col, val);
        } else if let Some(col) = extract_col(right)
            && let Some(val) = eval_const(left)
        {
            eq_consts.insert(col, val);
        }
    }

    for (suffix, cols) in key_sets {
        let mut tuple = Vec::with_capacity(cols.len());
        let mut complete = true;
        for c in &cols {
            let Some(raw) = eq_consts.get(c) else {
                complete = false;
                break;
            };
            let Some(coerced) = coerce_exact_for_index(raw.clone(), meta.col_type(c)) else {
                complete = false;
                break;
            };
            tuple.push(coerced);
        }
        if complete {
            return Some((suffix, cols, tuple));
        }
    }
    None
}

/// One side of a B-tree index range bound on a column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexBound {
    Unbounded,
    Included(SqlVal),
    Excluded(SqlVal),
}

/// Index scan execution plan selected by `plan_index_scan`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexScanPlan {
    /// Exact O(log N) PK / unconditional UNIQUE point lookup (returns 0 or 1 row).
    UniqueEq {
        index_name: String,
        key_cols: Vec<String>,
        key_tuple: Vec<SqlVal>,
    },
    /// O(log N + K) B-tree lookup / prefix / range / `LIKE 'prefix%'` scan over a secondary
    /// (or partial) index stored in `CachedTable::secondary_indexes`.
    SecondaryRange {
        index_name: String,
        cols: Vec<String>,
        eq_prefix: Vec<SqlVal>,
        low: IndexBound,
        high: IndexBound,
    },
}

/// Parse a standalone SQL predicate expression (used for partial index `WHERE <predicate>`).
pub fn parse_sql_expr(expr_sql: &str) -> Result<Expr, SqlError> {
    let wrapped = format!("SELECT 1 WHERE {expr_sql}");
    let mut stmts = Parser::parse_sql(&PostgreSqlDialect {}, &wrapped)
        .map_err(|e| SqlError::syntax(format!("invalid index predicate '{expr_sql}': {e}")))?;
    if stmts.len() != 1 {
        return Err(SqlError::syntax(format!(
            "invalid index predicate '{expr_sql}'"
        )));
    }
    if let Statement::Query(q) = stmts.remove(0)
        && let ast::SetExpr::Select(sel) = *q.body
        && let Some(expr) = sel.selection
    {
        return Ok(expr);
    }
    Err(SqlError::syntax(format!(
        "invalid index predicate '{expr_sql}'"
    )))
}

/// Evaluate a parsed single-table predicate expression against one stored row.
pub fn eval_row_predicate(
    meta: &TableMeta,
    row: &BTreeMap<String, Option<String>>,
    expr: &Expr,
) -> bool {
    let dummy_cat = Catalog::default();
    let empty_ctx = QueryContext {
        db_name: "",
        branch_name: "",
        lsn: 0,
        catalog: &dummy_cat,
        table_rows: BTreeMap::new(),
        alias_rows: BTreeMap::new(),
        ctes: BTreeMap::new(),
    };
    let schema: Vec<(Option<String>, String)> =
        meta.columns.iter().map(|c| (None, c.clone())).collect();
    let vals: Vec<SqlVal> = meta
        .columns
        .iter()
        .map(|c| SqlVal::from_stored(row.get(c).and_then(|v| v.as_deref()), meta.col_type(c)))
        .collect();
    let scope = RowScope {
        schema: &schema,
        row: &vals,
        outer: None,
        fn_overrides: None,
    };
    matches!(eval_expr(&empty_ctx, expr, &scope), Ok(SqlVal::Bool(true)))
}

/// Compute the smallest string strictly greater than every string starting with `prefix`
/// (UTF-8 / Unicode scalar lexicographical order) for `LIKE 'prefix%'` B-tree range scans.
fn next_utf8_prefix(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(c) = chars.pop() {
        let code = c as u32;
        let next_code = if code == 0xD7FF {
            0xE000
        } else {
            code.saturating_add(1)
        };
        if let Some(next_ch) = char::from_u32(next_code) {
            chars.push(next_ch);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

fn normalize_conjunct_for_match(e: &Expr, qual: &str) -> String {
    fn strip(e: &Expr) -> &Expr {
        match e {
            Expr::Nested(x) => strip(x),
            other => other,
        }
    }
    let e = strip(e);
    match e {
        Expr::BinaryOp { left, op, right } => {
            let l = normalize_conjunct_for_match(left, qual);
            let r = normalize_conjunct_for_match(right, qual);
            // Canonicalize commutative `=` order so `active = true` matches `true = active`.
            if matches!(op, BinaryOperator::Eq) && l > r {
                format!("({r} = {l})")
            } else {
                format!("({l} {op} {r})")
            }
        }
        Expr::Identifier(id) => ident_lower(id),
        Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
            let q = ident_lower(&parts[parts.len() - 2]);
            let c = ident_lower(&parts[parts.len() - 1]);
            if q == qual { c } else { format!("{q}.{c}") }
        }
        Expr::IsNull(x) => format!("({} IS NULL)", normalize_conjunct_for_match(x, qual)),
        Expr::IsNotNull(x) => format!("({} IS NOT NULL)", normalize_conjunct_for_match(x, qual)),
        Expr::IsTrue(x) => format!("({} = true)", normalize_conjunct_for_match(x, qual)),
        Expr::IsFalse(x) => format!("({} = false)", normalize_conjunct_for_match(x, qual)),
        other => other.to_string().to_ascii_lowercase(),
    }
}

fn predicate_implied_by_where(pred_sql: &str, qual: &str, query_conjuncts: &[&Expr]) -> bool {
    let Ok(pred_expr) = parse_sql_expr(pred_sql) else {
        return false;
    };
    let mut pred_conjuncts = Vec::new();
    split_and_conjuncts(&pred_expr, &mut pred_conjuncts);
    if pred_conjuncts.is_empty() {
        return false;
    }
    let query_norm: BTreeSet<String> = query_conjuncts
        .iter()
        .map(|c| normalize_conjunct_for_match(c, qual))
        .collect();
    pred_conjuncts
        .iter()
        .all(|pc| query_norm.contains(&normalize_conjunct_for_match(pc, qual)))
}

/// Exact, non-lossy coercion for B-tree index bounds and equality keys.
///
/// Unlike `SqlVal::coerce`, this NEVER rounds a non-integer `Float` into an `Int`/`BigInt`
/// (which would break monotonicity on range predicates like `WHERE int_col > 10.6`!).
fn coerce_exact_for_index(raw: SqlVal, ty: SqlType) -> Option<SqlVal> {
    if raw.is_null() {
        return None;
    }
    match ty {
        SqlType::Int | SqlType::BigInt => match raw {
            SqlVal::Int(n) => Some(SqlVal::Int(n)),
            SqlVal::Float(f)
                if f.is_finite()
                    && f.fract() == 0.0
                    && f >= (i64::MIN as f64)
                    && f <= (i64::MAX as f64) =>
            {
                Some(SqlVal::Int(f as i64))
            }
            SqlVal::Text(s) => s.trim().parse::<i64>().ok().map(SqlVal::Int),
            _ => None,
        },
        SqlType::Float => match raw {
            SqlVal::Float(f) if f.is_finite() => {
                Some(SqlVal::Float(if f == 0.0 { 0.0 } else { f }))
            }
            SqlVal::Int(n) => Some(SqlVal::Float(n as f64)),
            SqlVal::Text(s) => s
                .trim()
                .parse::<f64>()
                .ok()
                .filter(|f| f.is_finite())
                .map(|f| SqlVal::Float(if f == 0.0 { 0.0 } else { f })),
            _ => None,
        },
        SqlType::Bool => match raw {
            SqlVal::Bool(b) => Some(SqlVal::Bool(b)),
            SqlVal::Text(s) => parse_pg_bool(&s).map(SqlVal::Bool),
            _ => None,
        },
        SqlType::Text | SqlType::Jsonb => match raw {
            SqlVal::Text(s) => Some(SqlVal::Text(s)),
            _ => None,
        },
        other => raw.coerce(other).ok().filter(|v| !v.is_null()),
    }
}

/// Select the best O(log N) / O(log N + K) `IndexScanPlan` for a single-table `WHERE` clause,
/// considering PK/UNIQUE equality, secondary & composite indexes, B-tree range predicates
/// (`>`, `>=`, `<`, `<=`, `BETWEEN`), prefix `LIKE 'foo%'`, and partial index predicates.
pub fn plan_index_scan(meta: &TableMeta, qual: &str, selection: &Expr) -> Option<IndexScanPlan> {
    if let Some((suffix, key_cols, key_tuple)) = extract_unique_eq_lookup(meta, qual, selection) {
        return Some(IndexScanPlan::UniqueEq {
            index_name: suffix,
            key_cols,
            key_tuple,
        });
    }
    if meta.indexes.is_empty() {
        return None;
    }

    let mut conjuncts = Vec::new();
    split_and_conjuncts(selection, &mut conjuncts);

    let dummy_cat = Catalog::default();
    let empty_ctx = QueryContext {
        db_name: "",
        branch_name: "",
        lsn: 0,
        catalog: &dummy_cat,
        table_rows: BTreeMap::new(),
        alias_rows: BTreeMap::new(),
        ctes: BTreeMap::new(),
    };
    let empty_scope = RowScope::empty(None);

    let extract_col = |e: &Expr| -> Option<String> {
        let inner = match e {
            Expr::Nested(x) => x.as_ref(),
            other => other,
        };
        match inner {
            Expr::Identifier(id) => {
                let c = ident_lower(id);
                meta.columns.contains(&c).then_some(c)
            }
            Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                let q = ident_lower(&parts[parts.len() - 2]);
                let c = ident_lower(&parts[parts.len() - 1]);
                (q == qual && meta.columns.contains(&c)).then_some(c)
            }
            _ => None,
        }
    };

    let eval_const = |e: &Expr| -> Option<SqlVal> {
        if expr_contains_subquery(e) {
            return None;
        }
        let mut refs = Vec::new();
        collect_col_refs(e, &mut refs);
        if !refs.is_empty() {
            return None;
        }
        eval_expr(&empty_ctx, e, &empty_scope)
            .ok()
            .filter(|v| !v.is_null())
    };

    let mut eq_consts: BTreeMap<String, SqlVal> = BTreeMap::new();
    let mut range_bounds: BTreeMap<String, (IndexBound, IndexBound)> = BTreeMap::new();

    let tighten_low =
        |entry: &mut (IndexBound, IndexBound), cand: IndexBound| match (&entry.0, &cand) {
            (IndexBound::Unbounded, _) => entry.0 = cand,
            (IndexBound::Included(cur), IndexBound::Included(v)) if v > cur => entry.0 = cand,
            (IndexBound::Included(cur), IndexBound::Excluded(v)) if v >= cur => entry.0 = cand,
            (IndexBound::Excluded(cur), IndexBound::Included(v)) if v > cur => entry.0 = cand,
            (IndexBound::Excluded(cur), IndexBound::Excluded(v)) if v > cur => entry.0 = cand,
            _ => {}
        };
    let tighten_high =
        |entry: &mut (IndexBound, IndexBound), cand: IndexBound| match (&entry.1, &cand) {
            (IndexBound::Unbounded, _) => entry.1 = cand,
            (IndexBound::Included(cur), IndexBound::Included(v)) if v < cur => entry.1 = cand,
            (IndexBound::Included(cur), IndexBound::Excluded(v)) if v <= cur => entry.1 = cand,
            (IndexBound::Excluded(cur), IndexBound::Included(v)) if v < cur => entry.1 = cand,
            (IndexBound::Excluded(cur), IndexBound::Excluded(v)) if v < cur => entry.1 = cand,
            _ => {}
        };

    for &c in &conjuncts {
        let inner = match c {
            Expr::Nested(x) => x.as_ref(),
            other => other,
        };
        match inner {
            Expr::BinaryOp { left, op, right } => {
                let (col_opt, val_opt, flipped) =
                    if let (Some(col), Some(val)) = (extract_col(left), eval_const(right)) {
                        (Some(col), Some(val), false)
                    } else if let (Some(col), Some(val)) = (extract_col(right), eval_const(left)) {
                        (Some(col), Some(val), true)
                    } else {
                        (None, None, false)
                    };
                let (Some(col), Some(raw_val)) = (col_opt, val_opt) else {
                    continue;
                };
                let Some(val) = coerce_exact_for_index(raw_val, meta.col_type(&col)) else {
                    continue;
                };
                let eff_op = if flipped {
                    match op {
                        BinaryOperator::Gt => Some(BinaryOperator::Lt),
                        BinaryOperator::GtEq => Some(BinaryOperator::LtEq),
                        BinaryOperator::Lt => Some(BinaryOperator::Gt),
                        BinaryOperator::LtEq => Some(BinaryOperator::GtEq),
                        BinaryOperator::Eq => Some(BinaryOperator::Eq),
                        _ => None,
                    }
                } else {
                    Some(op.clone())
                };
                match eff_op {
                    Some(BinaryOperator::Eq) => {
                        eq_consts.insert(col, val);
                    }
                    Some(BinaryOperator::Gt) => {
                        let e = range_bounds
                            .entry(col)
                            .or_insert((IndexBound::Unbounded, IndexBound::Unbounded));
                        tighten_low(e, IndexBound::Excluded(val));
                    }
                    Some(BinaryOperator::GtEq) => {
                        let e = range_bounds
                            .entry(col)
                            .or_insert((IndexBound::Unbounded, IndexBound::Unbounded));
                        tighten_low(e, IndexBound::Included(val));
                    }
                    Some(BinaryOperator::Lt) => {
                        let e = range_bounds
                            .entry(col)
                            .or_insert((IndexBound::Unbounded, IndexBound::Unbounded));
                        tighten_high(e, IndexBound::Excluded(val));
                    }
                    Some(BinaryOperator::LtEq) => {
                        let e = range_bounds
                            .entry(col)
                            .or_insert((IndexBound::Unbounded, IndexBound::Unbounded));
                        tighten_high(e, IndexBound::Included(val));
                    }
                    _ => {}
                }
            }
            Expr::Between {
                expr,
                negated: false,
                low,
                high,
            } => {
                if let (Some(col), Some(lo), Some(hi)) =
                    (extract_col(expr), eval_const(low), eval_const(high))
                    && let (Some(lo_c), Some(hi_c)) = (
                        coerce_exact_for_index(lo, meta.col_type(&col)),
                        coerce_exact_for_index(hi, meta.col_type(&col)),
                    )
                {
                    let e = range_bounds
                        .entry(col)
                        .or_insert((IndexBound::Unbounded, IndexBound::Unbounded));
                    tighten_low(e, IndexBound::Included(lo_c));
                    tighten_high(e, IndexBound::Included(hi_c));
                }
            }
            Expr::Like {
                negated: false,
                any: false,
                expr,
                pattern,
                escape_char: None,
                ..
            } => {
                if let (Some(col), Some(SqlVal::Text(pat))) =
                    (extract_col(expr), eval_const(pattern))
                    && meta.col_type(&col) == SqlType::Text
                    && !pat.contains('\\')
                {
                    let prefix_end = pat.find(['%', '_']).unwrap_or(pat.len());
                    let prefix = &pat[..prefix_end];
                    if !prefix.is_empty() {
                        if prefix_end == pat.len() {
                            eq_consts.insert(col, SqlVal::Text(prefix.to_string()));
                        } else {
                            let e = range_bounds
                                .entry(col)
                                .or_insert((IndexBound::Unbounded, IndexBound::Unbounded));
                            tighten_low(e, IndexBound::Included(SqlVal::Text(prefix.to_string())));
                            if let Some(upper) = next_utf8_prefix(prefix) {
                                tighten_high(e, IndexBound::Excluded(SqlVal::Text(upper)));
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }

    let mut best: Option<(usize, IndexScanPlan)> = None;
    for idx in &meta.indexes {
        if idx.columns.is_empty() {
            continue;
        }
        if let Some(pred) = &idx.predicate
            && !predicate_implied_by_where(pred, qual, &conjuncts)
        {
            continue;
        }
        let mut eq_prefix = Vec::new();
        for c in &idx.columns {
            if let Some(val) = eq_consts.get(c) {
                eq_prefix.push(val.clone());
            } else {
                break;
            }
        }
        let (low, high) = if eq_prefix.len() < idx.columns.len() {
            range_bounds
                .get(&idx.columns[eq_prefix.len()])
                .cloned()
                .unwrap_or((IndexBound::Unbounded, IndexBound::Unbounded))
        } else {
            (IndexBound::Unbounded, IndexBound::Unbounded)
        };
        let has_range =
            !matches!(low, IndexBound::Unbounded) || !matches!(high, IndexBound::Unbounded);
        if eq_prefix.is_empty() && !has_range {
            continue;
        }
        let score = eq_prefix.len() * 10
            + usize::from(has_range) * 5
            + usize::from(idx.predicate.is_some()) * 2
            + usize::from(eq_prefix.len() == idx.columns.len()) * 3;
        let plan = IndexScanPlan::SecondaryRange {
            index_name: idx.name.clone(),
            cols: idx.columns.clone(),
            eq_prefix,
            low,
            high,
        };
        if best.as_ref().is_none_or(|(s, _)| score > *s) {
            best = Some((score, plan));
        }
    }

    best.map(|(_, plan)| plan)
}

/// Produce a real PostgreSQL-style `EXPLAIN` execution plan reflecting Mini-Neon's actual
/// operators (`IndexScan`, `SeqScan`, `HashJoin`, `NestedLoop`, `HashAggregate`, `Sort`, `Limit`).
pub fn explain_statement(catalog: &Catalog, stmt: &Statement) -> Vec<String> {
    let mut lines = Vec::new();
    match stmt {
        Statement::Query(q) => explain_query(catalog, q, 0, &mut lines),
        Statement::Insert(ins) => {
            lines.push(format!("Insert on {}", ins.table));
            if let Some(src) = &ins.source {
                explain_query(catalog, src, 1, &mut lines);
            }
        }
        Statement::Update(upd) => {
            lines.push(format!("Update on {}", upd.table));
            if let Some(sel) = &upd.selection {
                lines.push(format!("  Filter: {sel}"));
            }
        }
        Statement::Delete(del) => {
            lines.push(format!("Delete ({del})"));
            if let Some(sel) = &del.selection {
                lines.push(format!("  Filter: {sel}"));
            }
        }
        other => lines.push(format!("Utility ({other})")),
    }
    lines
}

fn explain_indent(depth: usize) -> String {
    if depth == 0 {
        String::new()
    } else {
        format!("{}->  ", "  ".repeat(depth - 1))
    }
}

fn explain_query(catalog: &Catalog, q: &Query, mut depth: usize, out: &mut Vec<String>) {
    if let Some(w) = &q.with {
        for cte in &w.cte_tables {
            out.push(format!(
                "{}CTE {}",
                explain_indent(depth),
                ident_lower(&cte.alias.name)
            ));
            explain_query(catalog, &cte.query, depth + 1, out);
        }
    }
    if let Some(ast::LimitClause::LimitOffset { limit, offset, .. }) = &q.limit_clause
        && (limit.is_some() || offset.is_some())
    {
        out.push(format!("{}Limit", explain_indent(depth)));
        depth += 1;
    }
    if let Some(ob) = &q.order_by
        && let ast::OrderByKind::Expressions(es) = &ob.kind
        && !es.is_empty()
    {
        let keys: Vec<String> = es.iter().map(ToString::to_string).collect();
        out.push(format!(
            "{}Sort (keys: {})",
            explain_indent(depth),
            keys.join(", ")
        ));
        depth += 1;
    }
    match q.body.as_ref() {
        SetExpr::Select(sel) => explain_select(catalog, sel, depth, out),
        SetExpr::SetOperation {
            op, left, right, ..
        } => {
            out.push(format!("{}SetOp ({op:?})", explain_indent(depth)));
            if let SetExpr::Select(s) = left.as_ref() {
                explain_select(catalog, s, depth + 1, out);
            }
            if let SetExpr::Select(s) = right.as_ref() {
                explain_select(catalog, s, depth + 1, out);
            }
        }
        SetExpr::Query(sub) => explain_query(catalog, sub, depth, out),
        SetExpr::Values(_) => out.push(format!("{}Values Scan", explain_indent(depth))),
        _ => out.push(format!("{}Query", explain_indent(depth))),
    }
}

fn explain_select(catalog: &Catalog, sel: &Select, mut depth: usize, out: &mut Vec<String>) {
    if sel.distinct.is_some() {
        out.push(format!("{}Unique (DISTINCT)", explain_indent(depth)));
        depth += 1;
    }
    let has_aggs = matches!(&sel.group_by, GroupByExpr::Expressions(es, _) if !es.is_empty())
        || sel.having.is_some()
        || sel.projection.iter().any(select_item_has_agg);
    if has_aggs {
        out.push(format!("{}HashAggregate", explain_indent(depth)));
        depth += 1;
    }

    if sel.from.is_empty() {
        out.push(format!("{}Result", explain_indent(depth)));
        return;
    }

    // Single table with possible PK/UNIQUE IndexScan fast path!
    if sel.from.len() == 1
        && sel.from[0].joins.is_empty()
        && let TableFactor::Table {
            name,
            alias,
            args: None,
            ..
        } = &sel.from[0].relation
    {
        let tname = obj_name_last(name);
        let qual = alias
            .as_ref()
            .map(|a| ident_lower(&a.name))
            .unwrap_or_else(|| tname.clone());
        if let Some(meta) = catalog.tables.get(&tname)
            && let Some(where_e) = &sel.selection
            && let Some(plan) = plan_index_scan(meta, &qual, where_e)
        {
            match plan {
                IndexScanPlan::UniqueEq {
                    index_name,
                    key_cols,
                    ..
                } => {
                    out.push(format!(
                        "{}IndexScan on {tname} using {tname}_{index_name} (key: {})",
                        explain_indent(depth),
                        key_cols.join(", ")
                    ));
                }
                IndexScanPlan::SecondaryRange {
                    index_name, cols, ..
                } => {
                    out.push(format!(
                        "{}IndexScan on {tname} using {index_name} (key: {})",
                        explain_indent(depth),
                        cols.join(", ")
                    ));
                }
            }
            out.push(format!("{}  Filter: {where_e}", "  ".repeat(depth)));
            return;
        }
        out.push(format!("{}SeqScan on {tname}", explain_indent(depth)));
        if let Some(where_e) = &sel.selection {
            out.push(format!("{}  Filter: {where_e}", "  ".repeat(depth)));
        }
        return;
    }

    // Multi-table / JOIN plan.
    if sel.from.len() > 1 {
        let mut where_c = Vec::new();
        if let Some(w) = &sel.selection {
            split_and_conjuncts(w, &mut where_c);
        }
        let has_equi = where_c.iter().any(|e| {
            matches!(
                e,
                Expr::BinaryOp {
                    op: BinaryOperator::Eq,
                    ..
                }
            )
        });
        out.push(format!(
            "{}{} (comma-join, {} relations)",
            explain_indent(depth),
            if has_equi { "HashJoin" } else { "CrossJoin" },
            sel.from.len()
        ));
        for twj in &sel.from {
            explain_twj(catalog, twj, depth + 1, out);
        }
    } else {
        explain_twj(catalog, &sel.from[0], depth, out);
    }
    if let Some(where_e) = &sel.selection {
        out.push(format!("{}  Filter: {where_e}", "  ".repeat(depth)));
    }
}

fn explain_twj(catalog: &Catalog, twj: &ast::TableWithJoins, depth: usize, out: &mut Vec<String>) {
    if twj.joins.is_empty() {
        explain_tf(catalog, &twj.relation, depth, out);
        return;
    }
    for j in twj.joins.iter().rev() {
        let (kind_str, is_hash) = match &j.join_operator {
            JoinOperator::CrossJoin(_) => ("Cross", false),
            JoinOperator::Join(c) | JoinOperator::Inner(c) => ("Inner", constraint_is_hash(c)),
            JoinOperator::Left(c) | JoinOperator::LeftOuter(c) => ("Left", constraint_is_hash(c)),
            JoinOperator::Right(c) | JoinOperator::RightOuter(c) => {
                ("Right", constraint_is_hash(c))
            }
            JoinOperator::FullOuter(c) => ("Full", constraint_is_hash(c)),
            _ => ("Join", false),
        };
        let op = if kind_str == "Cross" {
            "CrossJoin"
        } else if is_hash {
            "HashJoin"
        } else {
            "NestedLoop"
        };
        out.push(format!("{}{op} ({kind_str})", explain_indent(depth)));
    }
    explain_tf(catalog, &twj.relation, depth + 1, out);
    for j in &twj.joins {
        explain_tf(catalog, &j.relation, depth + 1, out);
    }
}

fn constraint_is_hash(c: &JoinConstraint) -> bool {
    match c {
        JoinConstraint::Natural | JoinConstraint::Using(_) => true,
        JoinConstraint::On(e) => {
            let mut cs = Vec::new();
            split_and_conjuncts(e, &mut cs);
            cs.iter().any(|x| {
                matches!(
                    x,
                    Expr::BinaryOp {
                        op: BinaryOperator::Eq,
                        ..
                    }
                )
            })
        }
        _ => false,
    }
}

fn explain_tf(catalog: &Catalog, tf: &TableFactor, depth: usize, out: &mut Vec<String>) {
    match tf {
        TableFactor::Table { name, args, .. } => {
            let tname = obj_name_last(name);
            if args.is_some() && tname == "generate_series" {
                out.push(format!("{}GenerateSeries", explain_indent(depth)));
            } else if catalog.tables.contains_key(&tname) {
                out.push(format!("{}SeqScan on {tname}", explain_indent(depth)));
            } else {
                out.push(format!("{}CteScan on {tname}", explain_indent(depth)));
            }
        }
        TableFactor::Derived { subquery, .. } => {
            out.push(format!("{}SubqueryScan", explain_indent(depth)));
            explain_query(catalog, subquery, depth + 1, out);
        }
        TableFactor::UNNEST { .. } => out.push(format!("{}UnnestScan", explain_indent(depth))),
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => explain_twj(catalog, table_with_joins, depth, out),
        _ => out.push(format!("{}Scan", explain_indent(depth))),
    }
}

/// Collect the exact set of base catalog table names referenced by `query` (recursing into
/// CTEs, derived subqueries, JOINs, WHERE/SELECT/HAVING subqueries, and expanding `catalog.views`)
/// so `NeonCompute` loads ONLY the tables touched by the query instead of scanning every table.
pub fn collect_query_tables(catalog: &Catalog, q: &Query) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut visited_views = BTreeSet::new();
    collect_query_tables_inner(catalog, q, &mut out, &mut visited_views);
    out
}

pub fn collect_with_tables(catalog: &Catalog, with: &ast::With, out: &mut BTreeSet<String>) {
    let mut visited_views = BTreeSet::new();
    for cte in &with.cte_tables {
        collect_query_tables_inner(catalog, &cte.query, out, &mut visited_views);
    }
}

pub fn collect_twj_tables(
    catalog: &Catalog,
    twj: &ast::TableWithJoins,
    out: &mut BTreeSet<String>,
) {
    let mut visited_views = BTreeSet::new();
    collect_twj_tables_inner(catalog, twj, out, &mut visited_views);
}

pub fn collect_expr_tables(catalog: &Catalog, expr: &Expr, out: &mut BTreeSet<String>) {
    let mut visited_views = BTreeSet::new();
    collect_expr_tables_inner(catalog, expr, out, &mut visited_views);
}

fn record_table_or_view(
    catalog: &Catalog,
    name: &ObjectName,
    out: &mut BTreeSet<String>,
    visited_views: &mut BTreeSet<String>,
) {
    let tname = obj_name_last(name);
    if catalog.tables.contains_key(&tname) {
        out.insert(tname);
    } else if let Some(view_sql) = catalog.views.get(&tname)
        && visited_views.insert(tname)
        && let Ok(stmts) = parse_pg_sql(view_sql)
        && let Some(Statement::Query(vq)) = stmts.into_iter().next()
    {
        collect_query_tables_inner(catalog, &vq, out, visited_views);
    }
}

fn collect_query_tables_inner(
    catalog: &Catalog,
    q: &Query,
    out: &mut BTreeSet<String>,
    visited_views: &mut BTreeSet<String>,
) {
    if let Some(w) = &q.with {
        for cte in &w.cte_tables {
            collect_query_tables_inner(catalog, &cte.query, out, visited_views);
        }
    }
    collect_set_expr_tables(catalog, q.body.as_ref(), out, visited_views);
    if let Some(ob) = &q.order_by
        && let ast::OrderByKind::Expressions(exprs) = &ob.kind
    {
        for e in exprs {
            collect_expr_tables_inner(catalog, &e.expr, out, visited_views);
        }
    }
}

fn collect_set_expr_tables(
    catalog: &Catalog,
    body: &SetExpr,
    out: &mut BTreeSet<String>,
    visited_views: &mut BTreeSet<String>,
) {
    match body {
        SetExpr::Select(sel) => {
            for twj in &sel.from {
                collect_twj_tables_inner(catalog, twj, out, visited_views);
            }
            for item in &sel.projection {
                match item {
                    SelectItem::UnnamedExpr(e)
                    | SelectItem::ExprWithAlias { expr: e, .. }
                    | SelectItem::ExprWithAliases { expr: e, .. } => {
                        collect_expr_tables_inner(catalog, e, out, visited_views);
                    }
                    _ => {}
                }
            }
            if let Some(w) = &sel.selection {
                collect_expr_tables_inner(catalog, w, out, visited_views);
            }
            if let Some(h) = &sel.having {
                collect_expr_tables_inner(catalog, h, out, visited_views);
            }
            if let GroupByExpr::Expressions(es, _) = &sel.group_by {
                for e in es {
                    collect_expr_tables_inner(catalog, e, out, visited_views);
                }
            }
        }
        SetExpr::Query(subq) => collect_query_tables_inner(catalog, subq, out, visited_views),
        SetExpr::SetOperation { left, right, .. } => {
            collect_set_expr_tables(catalog, left, out, visited_views);
            collect_set_expr_tables(catalog, right, out, visited_views);
        }
        SetExpr::Values(v) => {
            for row in &v.rows {
                for e in &row.content {
                    collect_expr_tables_inner(catalog, e, out, visited_views);
                }
            }
        }
        _ => {}
    }
}

fn collect_twj_tables_inner(
    catalog: &Catalog,
    twj: &ast::TableWithJoins,
    out: &mut BTreeSet<String>,
    visited_views: &mut BTreeSet<String>,
) {
    collect_tf_tables(catalog, &twj.relation, out, visited_views);
    for j in &twj.joins {
        collect_tf_tables(catalog, &j.relation, out, visited_views);
        match &j.join_operator {
            JoinOperator::Join(JoinConstraint::On(e))
            | JoinOperator::Inner(JoinConstraint::On(e))
            | JoinOperator::Left(JoinConstraint::On(e))
            | JoinOperator::LeftOuter(JoinConstraint::On(e))
            | JoinOperator::Right(JoinConstraint::On(e))
            | JoinOperator::RightOuter(JoinConstraint::On(e))
            | JoinOperator::FullOuter(JoinConstraint::On(e)) => {
                collect_expr_tables_inner(catalog, e, out, visited_views);
            }
            _ => {}
        }
    }
}

fn collect_tf_tables(
    catalog: &Catalog,
    tf: &TableFactor,
    out: &mut BTreeSet<String>,
    visited_views: &mut BTreeSet<String>,
) {
    match tf {
        TableFactor::Table { name, args, .. } => {
            record_table_or_view(catalog, name, out, visited_views);
            if let Some(targs) = args {
                for a in &targs.args {
                    if let Ok(e) = extract_func_arg_expr(a) {
                        collect_expr_tables_inner(catalog, e, out, visited_views);
                    }
                }
            }
        }
        TableFactor::Derived { subquery, .. } => {
            collect_query_tables_inner(catalog, subquery, out, visited_views);
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            collect_twj_tables_inner(catalog, table_with_joins, out, visited_views);
        }
        TableFactor::UNNEST { array_exprs, .. } => {
            for e in array_exprs {
                collect_expr_tables_inner(catalog, e, out, visited_views);
            }
        }
        _ => {}
    }
}

fn collect_expr_tables_inner(
    catalog: &Catalog,
    expr: &Expr,
    out: &mut BTreeSet<String>,
    visited_views: &mut BTreeSet<String>,
) {
    match expr {
        Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => {
            collect_query_tables_inner(catalog, q, out, visited_views);
        }
        Expr::In { expr, target, .. } => {
            collect_expr_tables_inner(catalog, expr, out, visited_views);
            match target {
                ast::InTarget::Subquery(q) => {
                    collect_query_tables_inner(catalog, q, out, visited_views);
                }
                ast::InTarget::Table { name, .. } => {
                    record_table_or_view(catalog, name, out, visited_views);
                }
                ast::InTarget::List(es) => {
                    for e in es {
                        collect_expr_tables_inner(catalog, e, out, visited_views);
                    }
                }
                _ => {}
            }
        }
        Expr::BinaryOp { left, right, .. }
        | Expr::AnyOp { left, right, .. }
        | Expr::IsDistinctFrom(left, right)
        | Expr::IsNotDistinctFrom(left, right) => {
            collect_expr_tables_inner(catalog, left, out, visited_views);
            collect_expr_tables_inner(catalog, right, out, visited_views);
        }
        Expr::UnaryOp { expr, .. }
        | Expr::Nested(expr)
        | Expr::Cast { expr, .. }
        | Expr::Extract { expr, .. }
        | Expr::Floor { expr, .. }
        | Expr::Ceil { expr, .. }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsTrue(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotFalse(expr) => {
            collect_expr_tables_inner(catalog, expr, out, visited_views);
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_expr_tables_inner(catalog, expr, out, visited_views);
            collect_expr_tables_inner(catalog, low, out, visited_views);
            collect_expr_tables_inner(catalog, high, out, visited_views);
        }
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            collect_expr_tables_inner(catalog, expr, out, visited_views);
            collect_expr_tables_inner(catalog, pattern, out, visited_views);
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                collect_expr_tables_inner(catalog, o, out, visited_views);
            }
            for c in conditions {
                collect_expr_tables_inner(catalog, &c.condition, out, visited_views);
                collect_expr_tables_inner(catalog, &c.result, out, visited_views);
            }
            if let Some(e) = else_result {
                collect_expr_tables_inner(catalog, e, out, visited_views);
            }
        }
        Expr::Function(f) => {
            for a in func_arg_exprs(&f.args) {
                collect_expr_tables_inner(catalog, a, out, visited_views);
            }
            if let Some(flt) = &f.filter {
                collect_expr_tables_inner(catalog, flt, out, visited_views);
            }
            if let Some(ast::WindowType::WindowSpec(ws)) = &f.over {
                for p in &ws.partition_by {
                    collect_expr_tables_inner(catalog, p, out, visited_views);
                }
                for ob in &ws.order_by {
                    collect_expr_tables_inner(catalog, &ob.expr, out, visited_views);
                }
            }
        }
        Expr::CompoundFieldAccess { root, access_chain } => {
            collect_expr_tables_inner(catalog, root, out, visited_views);
            for acc in access_chain {
                if let ast::AccessExpr::Subscript(ast::Subscript::Index { index }) = acc {
                    collect_expr_tables_inner(catalog, index, out, visited_views);
                }
            }
        }
        Expr::Array(arr) => {
            for e in &arr.elem {
                collect_expr_tables_inner(catalog, e, out, visited_views);
            }
        }
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            collect_expr_tables_inner(catalog, expr, out, visited_views);
            if let Some(e) = substring_from {
                collect_expr_tables_inner(catalog, e, out, visited_views);
            }
            if let Some(e) = substring_for {
                collect_expr_tables_inner(catalog, e, out, visited_views);
            }
        }
        Expr::Trim {
            expr, trim_what, ..
        } => {
            collect_expr_tables_inner(catalog, expr, out, visited_views);
            if let Some(e) = trim_what {
                collect_expr_tables_inner(catalog, e, out, visited_views);
            }
        }
        Expr::Position { expr, r#in } => {
            collect_expr_tables_inner(catalog, expr, out, visited_views);
            collect_expr_tables_inner(catalog, r#in, out, visited_views);
        }
        _ => {}
    }
}

fn expr_has_window(expr: &Expr) -> bool {
    let mut wins = Vec::new();
    collect_window_funcs(expr, &mut wins);
    !wins.is_empty()
}

fn collect_window_funcs<'a>(expr: &'a Expr, out: &mut Vec<&'a ast::Function>) {
    match expr {
        Expr::Function(f) if f.over.is_some() => out.push(f),
        Expr::Function(f) => {
            for a in func_arg_exprs(&f.args) {
                collect_window_funcs(a, out);
            }
        }
        Expr::Nested(e) | Expr::UnaryOp { expr: e, .. } | Expr::Cast { expr: e, .. } => {
            collect_window_funcs(e, out)
        }
        Expr::BinaryOp { left, right, .. } => {
            collect_window_funcs(left, out);
            collect_window_funcs(right, out);
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                collect_window_funcs(o, out);
            }
            for c in conditions {
                collect_window_funcs(&c.condition, out);
                collect_window_funcs(&c.result, out);
            }
            if let Some(e) = else_result {
                collect_window_funcs(e, out);
            }
        }
        _ => {}
    }
}

fn compute_window_values(
    ctx: &QueryContext<'_>,
    base: &Relation,
    items: &[(String, ProjItem<'_>)],
    outer: Option<&RowScope<'_>>,
) -> Result<Vec<BTreeMap<String, SqlVal>>, SqlError> {
    let n = base.rows.len();
    let mut per_row: Vec<BTreeMap<String, SqlVal>> = vec![BTreeMap::new(); n];
    let mut funcs = Vec::new();
    for (_, it) in items {
        if let ProjItem::Expr(e) = it {
            collect_window_funcs(e, &mut funcs);
        }
    }
    for f in funcs {
        let key = f.to_string();
        let fname = obj_name_last(&f.name);
        let (part_by, order_by) = match &f.over {
            Some(ast::WindowType::WindowSpec(ws)) => {
                (ws.partition_by.as_slice(), ws.order_by.as_slice())
            }
            _ => (&[][..], &[][..]),
        };

        // Group row indices by PARTITION BY values.
        let mut partitions: BTreeMap<Vec<SqlVal>, Vec<usize>> = BTreeMap::new();
        for (ridx, row) in base.rows.iter().enumerate() {
            let scope = RowScope::new(&base.schema, row, outer);
            let mut pkey = Vec::with_capacity(part_by.len());
            for pe in part_by {
                pkey.push(eval_expr(ctx, pe, &scope)?);
            }
            partitions.entry(pkey).or_default().push(ridx);
        }

        let arg_exprs = func_arg_exprs(&f.args);
        for mut idxs in partitions.into_values() {
            if !order_by.is_empty() {
                let mut keyed: Vec<(Vec<SqlVal>, usize)> = Vec::with_capacity(idxs.len());
                for ridx in idxs {
                    let scope = RowScope::new(&base.schema, &base.rows[ridx], outer);
                    let mut okeys = Vec::with_capacity(order_by.len());
                    for ob in order_by {
                        okeys.push(eval_expr(ctx, &ob.expr, &scope)?);
                    }
                    keyed.push((okeys, ridx));
                }
                keyed.sort_by(|(ka, _), (kb, _)| {
                    for (i, ob) in order_by.iter().enumerate() {
                        let desc = matches!(ob.options.sort, Some(ast::OrderBySort::Desc));
                        let nulls_first = ob.options.nulls_first.unwrap_or(desc);
                        let ord = cmp_order_val(&ka[i], &kb[i], desc, nulls_first);
                        if ord != Ordering::Equal {
                            return ord;
                        }
                    }
                    Ordering::Equal
                });
                idxs = keyed.into_iter().map(|(_, i)| i).collect();
            }

            let mut running_sum_i = 0i64;
            let mut running_sum_f = 0f64;
            let mut sum_is_float = false;
            let mut sum_seen = false;
            let mut prev_val = SqlVal::Null;

            for (pos, &ridx) in idxs.iter().enumerate() {
                let scope = RowScope::new(&base.schema, &base.rows[ridx], outer);
                let val = match fname.as_str() {
                    "row_number" | "rank" | "dense_rank" => SqlVal::Int((pos + 1) as i64),
                    "count" => SqlVal::Int(if order_by.is_empty() {
                        idxs.len() as i64
                    } else {
                        (pos + 1) as i64
                    }),
                    "sum" => {
                        if let Some(ae) = arg_exprs.first() {
                            let v = eval_expr(ctx, ae, &scope)?;
                            match v {
                                SqlVal::Int(x) => {
                                    running_sum_i += x;
                                    running_sum_f += x as f64;
                                    sum_seen = true;
                                }
                                SqlVal::Float(x) => {
                                    running_sum_f += x;
                                    sum_is_float = true;
                                    sum_seen = true;
                                }
                                _ => {}
                            }
                        }
                        if !sum_seen {
                            SqlVal::Null
                        } else if sum_is_float {
                            SqlVal::Float(running_sum_f)
                        } else {
                            SqlVal::Int(running_sum_i)
                        }
                    }
                    "lag" => {
                        let cur = match arg_exprs.first() {
                            Some(ae) => eval_expr(ctx, ae, &scope)?,
                            None => SqlVal::Null,
                        };
                        let out = if pos == 0 {
                            SqlVal::Null
                        } else {
                            prev_val.clone()
                        };
                        prev_val = cur;
                        out
                    }
                    _ => SqlVal::Null,
                };
                per_row[ridx].insert(key.clone(), val);
            }
        }
    }
    Ok(per_row)
}
