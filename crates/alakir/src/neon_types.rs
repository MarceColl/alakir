//! Single-pass SQL Type Analyzer & Binder for Alakir Managed Postgres Level 2 (Mini-Neon).
//!
//! Replaces separate ad-hoc `Describe`, `ParameterDescription`, and `RETURNING` OID walkers with
//! ONE bottom-up `TypeEnv` pass that resolves schemas, CTEs, derived subqueries, `UNNEST`, joins,
//! scalar subqueries, and `$1..$N` placeholders together.

use std::collections::BTreeMap;

use sqlparser::ast::{
    self, AssignmentTarget, DataType, Expr, FromTable, FunctionArg, FunctionArgExpr,
    FunctionArguments, OnConflictAction, OnInsert, Query, SelectItem, SetExpr, Statement,
    TableFactor, TableObject, TableWithJoins, UpdateTableFromKind,
};

use crate::neon_sql::{Catalog, SqlType, TableMeta, default_expr_name, ident_lower, obj_name_last};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgType {
    Unknown,
    Bool,
    Int4,
    Int8,
    Float8,
    Text,
    Timestamptz,
    Interval,
    Jsonb,
    Int4Array,
    Int8Array,
    TextArray,
}

impl PgType {
    pub fn pg_oid(self) -> u32 {
        match self {
            Self::Bool => 16,
            Self::Int8 => 20,
            Self::Int4 => 23,
            Self::Unknown | Self::Text => 25,
            Self::Float8 => 701,
            Self::Int4Array => 1007,
            Self::TextArray => 1009,
            Self::Int8Array => 1016,
            Self::Timestamptz => 1184,
            Self::Interval => 1186,
            Self::Jsonb => 3802,
        }
    }

    pub fn from_sql_type(t: SqlType) -> Self {
        match t {
            SqlType::Bool => Self::Bool,
            SqlType::Int => Self::Int4,
            SqlType::BigInt => Self::Int8,
            SqlType::Float => Self::Float8,
            SqlType::Text => Self::Text,
            SqlType::Timestamptz => Self::Timestamptz,
            SqlType::Jsonb => Self::Jsonb,
            SqlType::TextArray => Self::TextArray,
        }
    }

    pub fn from_ast(dt: &DataType) -> Self {
        match dt {
            DataType::Interval { .. } => Self::Interval,
            DataType::Array(elem_def) => {
                let inner = match elem_def {
                    ast::ArrayElemTypeDef::AngleBracket(t)
                    | ast::ArrayElemTypeDef::SquareBracket(t, _)
                    | ast::ArrayElemTypeDef::Parenthesis(t)
                    | ast::ArrayElemTypeDef::ParenthesisNotNull(t)
                    | ast::ArrayElemTypeDef::Qualified(t, _) => Some(t.as_ref()),
                    ast::ArrayElemTypeDef::None => None,
                };
                match inner.map(Self::from_ast) {
                    Some(Self::Int8) => Self::Int8Array,
                    Some(Self::Int4) => Self::Int4Array,
                    _ => Self::TextArray,
                }
            }
            DataType::Custom(name, _) if obj_name_last(name) == "interval" => Self::Interval,
            other => Self::from_sql_type(SqlType::from_ast(other)),
        }
    }

    pub fn array_of(self) -> Self {
        match self {
            Self::Int8 => Self::Int8Array,
            Self::Int4 => Self::Int4Array,
            _ => Self::TextArray,
        }
    }

    pub fn elem_type(self) -> Self {
        match self {
            Self::Int8Array => Self::Int8,
            Self::Int4Array => Self::Int4,
            Self::TextArray => Self::Text,
            other => other,
        }
    }

    pub fn is_known(self) -> bool {
        !matches!(self, Self::Unknown)
    }
}

pub type TypedCols = Vec<(String, PgType)>;

#[derive(Debug, Clone, Default)]
pub struct AnalyzedStmt {
    pub param_types: Vec<PgType>,
    pub output_cols: TypedCols,
}

impl AnalyzedStmt {
    pub fn param_oids(&self) -> Vec<u32> {
        self.param_types.iter().map(|t| t.pg_oid()).collect()
    }

    pub fn output_names_and_oids(&self) -> Option<(Vec<String>, Vec<u32>)> {
        if self.output_cols.is_empty() {
            return None;
        }
        let names = self.output_cols.iter().map(|(c, _)| c.clone()).collect();
        let oids = self.output_cols.iter().map(|(_, t)| t.pg_oid()).collect();
        Some((names, oids))
    }
}

struct TypeEnv<'a> {
    catalog: &'a Catalog,
    ctes: BTreeMap<String, TypedCols>,
    relations: Vec<(Option<String>, TypedCols)>,
    outer: Option<&'a TypeEnv<'a>>,
}

impl<'a> TypeEnv<'a> {
    fn root(catalog: &'a Catalog) -> Self {
        Self {
            catalog,
            ctes: BTreeMap::new(),
            relations: Vec::new(),
            outer: None,
        }
    }

    fn child(&'a self) -> Self {
        Self {
            catalog: self.catalog,
            ctes: self.ctes.clone(),
            relations: Vec::new(),
            outer: Some(self),
        }
    }

    fn table_cols(meta: &TableMeta) -> TypedCols {
        meta.columns
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let ty =
                    PgType::from_sql_type(meta.col_types.get(i).copied().unwrap_or(SqlType::Text));
                (c.clone(), ty)
            })
            .collect()
    }

    fn lookup_named_relation(&self, name: &str) -> Option<TypedCols> {
        if let Some(cols) = self.ctes.get(name) {
            return Some(cols.clone());
        }
        self.catalog.tables.get(name).map(Self::table_cols)
    }

    fn add_table_factor(&mut self, tf: &TableFactor, params: &mut [PgType]) {
        match tf {
            TableFactor::Table {
                name, alias, args, ..
            } => {
                if let Some(targs) = args {
                    for a in &targs.args {
                        if let Some(e) = func_arg_expr(a) {
                            let _ = self.infer_expr(e, params);
                        }
                    }
                }
                let tname = obj_name_last(name);
                let qual = alias
                    .as_ref()
                    .map(|a| ident_lower(&a.name))
                    .unwrap_or_else(|| tname.clone());
                if let Some(mut cols) = self.lookup_named_relation(&tname) {
                    if let Some(a) = alias {
                        for (i, cd) in a.columns.iter().enumerate() {
                            if let Some(slot) = cols.get_mut(i) {
                                slot.0 = ident_lower(&cd.name);
                            }
                        }
                    }
                    self.relations.push((Some(qual), cols));
                }
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => {
                let mut sub_env = self.child();
                let mut cols = sub_env.analyze_query(subquery, params);
                let qual = alias.as_ref().map(|a| ident_lower(&a.name));
                if let Some(a) = alias {
                    for (i, cd) in a.columns.iter().enumerate() {
                        if let Some(slot) = cols.get_mut(i) {
                            slot.0 = ident_lower(&cd.name);
                        }
                    }
                }
                self.relations.push((qual, cols));
            }
            TableFactor::UNNEST {
                alias,
                array_exprs,
                with_offset,
                with_offset_alias,
                ..
            } => {
                let qual = alias.as_ref().map(|a| ident_lower(&a.name));
                let mut cols = Vec::new();
                for (i, ae) in array_exprs.iter().enumerate() {
                    let elem_ty = self.infer_expr(ae, params).elem_type();
                    let cname = alias
                        .as_ref()
                        .and_then(|a| a.columns.get(i))
                        .map(|cd| ident_lower(&cd.name))
                        .or_else(|| {
                            if array_exprs.len() == 1 {
                                qual.clone()
                            } else {
                                None
                            }
                        })
                        .unwrap_or_else(|| "unnest".to_string());
                    cols.push((cname, elem_ty));
                }
                if *with_offset {
                    let off = with_offset_alias
                        .as_ref()
                        .map(ident_lower)
                        .unwrap_or_else(|| "ordinality".to_string());
                    cols.push((off, PgType::Int8));
                }
                self.relations.push((qual, cols));
            }
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => self.add_table_with_joins(table_with_joins, params),
            _ => {}
        }
    }

    fn add_table_with_joins(&mut self, twj: &TableWithJoins, params: &mut [PgType]) {
        self.add_table_factor(&twj.relation, params);
        for j in &twj.joins {
            self.add_table_factor(&j.relation, params);
            if let ast::JoinOperator::Join(ast::JoinConstraint::On(e))
            | ast::JoinOperator::Inner(ast::JoinConstraint::On(e))
            | ast::JoinOperator::Left(ast::JoinConstraint::On(e))
            | ast::JoinOperator::LeftOuter(ast::JoinConstraint::On(e))
            | ast::JoinOperator::Right(ast::JoinConstraint::On(e))
            | ast::JoinOperator::RightOuter(ast::JoinConstraint::On(e))
            | ast::JoinOperator::FullOuter(ast::JoinConstraint::On(e)) = &j.join_operator
            {
                let _ = self.infer_expr(e, params);
            }
        }
    }

    fn resolve_col(&self, qual: Option<&str>, col: &str) -> PgType {
        if matches!(col, "xmax" | "xmin" | "tableoid") {
            return PgType::Int4;
        }
        for (rel_qual, cols) in &self.relations {
            if let Some(q) = qual
                && rel_qual.as_deref() != Some(q)
            {
                continue;
            }
            if let Some((_, ty)) = cols.iter().find(|(c, _)| c == col) {
                return *ty;
            }
        }
        if let Some(outer) = self.outer {
            return outer.resolve_col(qual, col);
        }
        PgType::Unknown
    }

    fn bind_expected(&self, expr: &Expr, expected: PgType, params: &mut [PgType]) {
        if let Some(idx) = placeholder_index(expr) {
            set_param(params, idx, expected);
            return;
        }
        match expr {
            Expr::Cast {
                expr: inner,
                data_type,
                ..
            } => {
                let cast_ty = PgType::from_ast(data_type);
                self.bind_expected(inner, cast_ty, params);
            }
            Expr::Nested(e) => self.bind_expected(e, expected, params),
            Expr::Function(f) => {
                let fname = obj_name_last(&f.name);
                if matches!(fname.as_str(), "coalesce" | "nullif")
                    && let FunctionArguments::List(l) = &f.args
                {
                    for a in &l.args {
                        if let Some(e) = func_arg_expr(a) {
                            self.bind_expected(e, expected, params);
                        }
                    }
                    return;
                }
                let _ = self.infer_expr(expr, params);
            }
            _ => {
                let _ = self.infer_expr(expr, params);
            }
        }
    }

    fn infer_expr(&self, expr: &Expr, params: &mut [PgType]) -> PgType {
        match expr {
            Expr::Identifier(id) => self.resolve_col(None, &ident_lower(id)),
            Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                let qual = ident_lower(&parts[parts.len() - 2]);
                let col = ident_lower(&parts[parts.len() - 1]);
                self.resolve_col(Some(&qual), &col)
            }
            Expr::Cast {
                expr: inner,
                data_type,
                ..
            } => {
                let cast_ty = PgType::from_ast(data_type);
                self.bind_expected(inner, cast_ty, params);
                cast_ty
            }
            Expr::TypedString(ts) => PgType::from_ast(&ts.data_type),
            Expr::Interval(_) => PgType::Interval,
            Expr::Value(v) => match &v.value {
                ast::Value::Boolean(_) => PgType::Bool,
                ast::Value::Number(s, _) => {
                    if s.contains('.') {
                        PgType::Float8
                    } else {
                        PgType::Int8
                    }
                }
                ast::Value::SingleQuotedString(_) | ast::Value::DoubleQuotedString(_) => {
                    PgType::Text
                }
                _ => PgType::Unknown,
            },
            Expr::Nested(e) => self.infer_expr(e, params),
            Expr::UnaryOp { op, expr: e } => match op {
                ast::UnaryOperator::Not => {
                    self.bind_expected(e, PgType::Bool, params);
                    PgType::Bool
                }
                _ => self.infer_expr(e, params),
            },
            Expr::BinaryOp { left, op, right } => {
                if let Some(idx) = placeholder_index(left) {
                    let rty = self.infer_expr(right, params);
                    if matches!(op, ast::BinaryOperator::StringConcat) {
                        set_param(params, idx, PgType::Text);
                    } else {
                        set_param(params, idx, rty);
                    }
                } else if let Some(idx) = placeholder_index(right) {
                    let lty = self.infer_expr(left, params);
                    if matches!(op, ast::BinaryOperator::StringConcat) {
                        set_param(params, idx, PgType::Text);
                    } else {
                        set_param(params, idx, lty);
                    }
                }
                let lty = self.infer_expr(left, params);
                let rty = self.infer_expr(right, params);
                match op {
                    ast::BinaryOperator::Eq
                    | ast::BinaryOperator::NotEq
                    | ast::BinaryOperator::Lt
                    | ast::BinaryOperator::LtEq
                    | ast::BinaryOperator::Gt
                    | ast::BinaryOperator::GtEq
                    | ast::BinaryOperator::And
                    | ast::BinaryOperator::Or
                    | ast::BinaryOperator::AtArrow => PgType::Bool,
                    ast::BinaryOperator::StringConcat => PgType::Text,
                    ast::BinaryOperator::Plus => {
                        if matches!(lty, PgType::Timestamptz) || matches!(rty, PgType::Timestamptz)
                        {
                            PgType::Timestamptz
                        } else if matches!(lty, PgType::Interval) || matches!(rty, PgType::Interval)
                        {
                            PgType::Interval
                        } else if lty.is_known() {
                            lty
                        } else {
                            rty
                        }
                    }
                    ast::BinaryOperator::Minus => {
                        if matches!(lty, PgType::Timestamptz) && matches!(rty, PgType::Timestamptz)
                        {
                            PgType::Interval
                        } else if matches!(lty, PgType::Timestamptz)
                            || matches!(rty, PgType::Timestamptz)
                        {
                            PgType::Timestamptz
                        } else if matches!(lty, PgType::Interval) || matches!(rty, PgType::Interval)
                        {
                            PgType::Interval
                        } else if lty.is_known() {
                            lty
                        } else {
                            rty
                        }
                    }
                    ast::BinaryOperator::Multiply => {
                        if matches!(lty, PgType::Interval) || matches!(rty, PgType::Interval) {
                            PgType::Interval
                        } else if lty.is_known() {
                            lty
                        } else {
                            rty
                        }
                    }
                    _ => {
                        if lty.is_known() {
                            lty
                        } else {
                            rty
                        }
                    }
                }
            }
            Expr::AnyOp { left, right, .. } => {
                let lty = self.infer_expr(left, params);
                let arr_ty = lty.array_of();
                self.bind_expected(right, arr_ty, params);
                PgType::Bool
            }
            Expr::Between {
                expr: e, low, high, ..
            } => {
                let ety = self.infer_expr(e, params);
                self.bind_expected(low, ety, params);
                self.bind_expected(high, ety, params);
                PgType::Bool
            }
            Expr::In {
                expr: e, target, ..
            } => {
                let ety = self.infer_expr(e, params);
                match target {
                    ast::InTarget::List(list) => {
                        for it in list {
                            self.bind_expected(it, ety, params);
                        }
                    }
                    ast::InTarget::Subquery(q) => {
                        let mut sub = self.child();
                        let _ = sub.analyze_query(q, params);
                    }
                    _ => {}
                }
                PgType::Bool
            }
            Expr::Like {
                expr: e, pattern, ..
            }
            | Expr::ILike {
                expr: e, pattern, ..
            } => {
                let _ = self.infer_expr(e, params);
                self.bind_expected(pattern, PgType::Text, params);
                PgType::Bool
            }
            Expr::IsNull(e) | Expr::IsNotNull(e) | Expr::IsTrue(e) | Expr::IsFalse(e) => {
                let _ = self.infer_expr(e, params);
                PgType::Bool
            }
            Expr::Exists { subquery, .. } => {
                let mut sub = self.child();
                let _ = sub.analyze_query(subquery, params);
                PgType::Bool
            }
            Expr::Subquery(subq) => {
                let mut sub = self.child();
                let cols = sub.analyze_query(subq, params);
                cols.first().map(|(_, t)| *t).unwrap_or(PgType::Unknown)
            }
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    let _ = self.infer_expr(op, params);
                }
                let mut out_ty = PgType::Unknown;
                for c in conditions {
                    let _ = self.infer_expr(&c.condition, params);
                    let rt = self.infer_expr(&c.result, params);
                    if !out_ty.is_known() && rt.is_known() {
                        out_ty = rt;
                    }
                }
                if let Some(el) = else_result {
                    let et = self.infer_expr(el, params);
                    if !out_ty.is_known() && et.is_known() {
                        out_ty = et;
                    }
                }
                out_ty
            }
            Expr::CompoundFieldAccess { root, access_chain } => {
                let rty = self.infer_expr(root, params);
                for acc in access_chain {
                    if let ast::AccessExpr::Subscript(ast::Subscript::Index { index }) = acc {
                        self.bind_expected(index, PgType::Int4, params);
                    }
                }
                rty.elem_type()
            }
            Expr::Extract { expr: e, .. } => {
                let _ = self.infer_expr(e, params);
                PgType::Float8
            }
            Expr::Function(f) => {
                let fname = obj_name_last(&f.name);
                if let Some(filter) = &f.filter {
                    let _ = self.infer_expr(filter, params);
                }
                let mut arg_types = Vec::new();
                if let FunctionArguments::List(l) = &f.args {
                    for a in &l.args {
                        if let Some(e) = func_arg_expr(a) {
                            if fname == "make_interval" {
                                self.bind_expected(e, PgType::Int4, params);
                                arg_types.push(PgType::Int4);
                            } else {
                                arg_types.push(self.infer_expr(e, params));
                            }
                        }
                    }
                    for c in &l.clauses {
                        if let ast::FunctionArgumentClause::OrderBy(obs) = c {
                            for ob in obs {
                                let _ = self.infer_expr(&ob.expr, params);
                            }
                        }
                    }
                }
                match fname.as_str() {
                    "count" | "row_number" | "rank" | "dense_rank" | "current_lsn" | "length"
                    | "char_length" | "character_length" | "strpos" | "array_length"
                    | "cardinality" => PgType::Int8,
                    "sum" => {
                        if matches!(arg_types.first(), Some(PgType::Float8)) {
                            PgType::Float8
                        } else {
                            PgType::Int8
                        }
                    }
                    "avg" | "sqrt" | "power" | "pow" | "floor" | "ceil" | "ceiling" | "round" => {
                        PgType::Float8
                    }
                    "now"
                    | "current_timestamp"
                    | "clock_timestamp"
                    | "statement_timestamp"
                    | "date_trunc" => PgType::Timestamptz,
                    "make_interval" => PgType::Interval,
                    "jsonb_build_object" | "json_build_object" => PgType::Jsonb,
                    "bool_and" | "bool_or" | "pg_is_in_recovery" => PgType::Bool,
                    "array_agg" => arg_types
                        .first()
                        .copied()
                        .unwrap_or(PgType::Text)
                        .array_of(),
                    "coalesce" | "nullif" | "min" | "max" | "lag" | "lead" | "generate_series" => {
                        arg_types
                            .into_iter()
                            .find(|t| t.is_known())
                            .unwrap_or(PgType::Unknown)
                    }
                    "md5" | "lower" | "upper" | "trim" | "btrim" | "ltrim" | "rtrim" | "substr"
                    | "substring" | "replace" | "concat" | "concat_ws" | "string_agg" => {
                        PgType::Text
                    }
                    _ => PgType::Unknown,
                }
            }
            _ => PgType::Unknown,
        }
    }

    fn analyze_with(&mut self, with: &ast::With, params: &mut [PgType]) {
        for cte in &with.cte_tables {
            let mut cte_env = self.child();
            let mut cols = cte_env.analyze_query(&cte.query, params);
            for (i, cd) in cte.alias.columns.iter().enumerate() {
                if let Some(slot) = cols.get_mut(i) {
                    slot.0 = ident_lower(&cd.name);
                }
            }
            self.ctes.insert(ident_lower(&cte.alias.name), cols);
        }
    }

    fn analyze_select(&mut self, sel: &ast::Select, params: &mut [PgType]) -> TypedCols {
        for twj in &sel.from {
            self.add_table_with_joins(twj, params);
        }
        if let Some(w) = &sel.selection {
            let _ = self.infer_expr(w, params);
        }
        let mut cols = Vec::new();
        for item in &sel.projection {
            match item {
                SelectItem::Wildcard(_) => {
                    for (_, rel_cols) in &self.relations {
                        cols.extend(rel_cols.clone());
                    }
                }
                SelectItem::QualifiedWildcard(kind, _) => {
                    let target = match kind {
                        ast::SelectItemQualifiedWildcardKind::ObjectName(n) => obj_name_last(n),
                        ast::SelectItemQualifiedWildcardKind::Expr(e) => {
                            e.to_string().trim_matches('"').to_ascii_lowercase()
                        }
                    };
                    for (rq, rel_cols) in &self.relations {
                        if rq.as_deref() == Some(target.as_str()) {
                            cols.extend(rel_cols.clone());
                        }
                    }
                }
                SelectItem::UnnamedExpr(e) => {
                    let ty = self.infer_expr(e, params);
                    cols.push((default_expr_name(e), ty));
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    let ty = self.infer_expr(expr, params);
                    cols.push((ident_lower(alias), ty));
                }
                SelectItem::ExprWithAliases { expr, aliases } => {
                    let ty = self.infer_expr(expr, params);
                    let cname = aliases
                        .first()
                        .map(ident_lower)
                        .unwrap_or_else(|| default_expr_name(expr));
                    cols.push((cname, ty));
                }
            }
        }
        if let Some(h) = &sel.having {
            let _ = self.infer_expr(h, params);
        }
        cols
    }

    fn analyze_set_expr(&mut self, expr: &SetExpr, params: &mut [PgType]) -> TypedCols {
        match expr {
            SetExpr::Select(sel) => self.analyze_select(sel, params),
            SetExpr::Query(subq) => {
                let mut e = self.child();
                e.analyze_query(subq, params)
            }
            SetExpr::SetOperation { left, right, .. } => {
                let lcols = {
                    let mut e = self.child();
                    e.analyze_set_expr(left, params)
                };
                {
                    let mut e = self.child();
                    let _ = e.analyze_set_expr(right, params);
                }
                lcols
            }
            SetExpr::Update(stmt) | SetExpr::Insert(stmt) | SetExpr::Delete(stmt) => {
                self.analyze_stmt_inner(stmt, params)
            }
            _ => Vec::new(),
        }
    }

    fn analyze_query(&mut self, q: &Query, params: &mut [PgType]) -> TypedCols {
        if let Some(with) = &q.with {
            self.analyze_with(with, params);
        }
        let cols = self.analyze_set_expr(q.body.as_ref(), params);
        if let Some(ast::LimitClause::LimitOffset { limit, offset, .. }) = &q.limit_clause {
            if let Some(l) = limit {
                self.bind_expected(l, PgType::Int8, params);
            }
            if let Some(o) = offset {
                self.bind_expected(&o.value, PgType::Int8, params);
            }
        }
        cols
    }

    fn analyze_returning(
        &self,
        tbl: &str,
        returning: Option<&[SelectItem]>,
        params: &mut [PgType],
    ) -> TypedCols {
        let Some(items) = returning else {
            return Vec::new();
        };
        let mut env = self.child();
        if let Some(meta) = self.catalog.tables.get(tbl) {
            env.relations
                .push((Some(tbl.to_string()), Self::table_cols(meta)));
        }
        let mut cols = Vec::new();
        for item in items {
            match item {
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                    if let Some(meta) = self.catalog.tables.get(tbl) {
                        cols.extend(Self::table_cols(meta));
                    }
                }
                SelectItem::UnnamedExpr(e) => {
                    cols.push((default_expr_name(e), env.infer_expr(e, params)));
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    cols.push((ident_lower(alias), env.infer_expr(expr, params)));
                }
                SelectItem::ExprWithAliases { expr, aliases } => {
                    let cname = aliases
                        .first()
                        .map(ident_lower)
                        .unwrap_or_else(|| default_expr_name(expr));
                    cols.push((cname, env.infer_expr(expr, params)));
                }
            }
        }
        cols
    }

    fn analyze_stmt_inner(&mut self, stmt: &Statement, params: &mut [PgType]) -> TypedCols {
        match stmt {
            Statement::ShowVariable { variable } => {
                let var = variable
                    .iter()
                    .map(ident_lower)
                    .collect::<Vec<_>>()
                    .join("_");
                vec![(
                    if var.is_empty() { "show".into() } else { var },
                    PgType::Text,
                )]
            }
            Statement::ShowTables { .. } => vec![("table_name".into(), PgType::Text)],
            Statement::Explain { .. } => vec![("QUERY PLAN".into(), PgType::Text)],
            Statement::Query(q) => self.analyze_query(q, params),
            Statement::Insert(ins) => {
                let TableObject::TableName(n) = &ins.table else {
                    return Vec::new();
                };
                let tbl = obj_name_last(n);
                let Some(meta) = self.catalog.tables.get(&tbl) else {
                    return Vec::new();
                };
                let target_cols: Vec<String> = if ins.columns.is_empty() {
                    meta.columns.clone()
                } else {
                    ins.columns.iter().map(obj_name_last).collect()
                };
                let mut env = self.child();
                env.relations
                    .push((Some(tbl.clone()), Self::table_cols(meta)));
                if let Some(src) = &ins.source {
                    match src.body.as_ref() {
                        SetExpr::Values(v) => {
                            for row in &v.rows {
                                for (i, expr) in row.content.iter().enumerate() {
                                    if let Some(col) = target_cols.get(i) {
                                        let expected = PgType::from_sql_type(meta.col_type(col));
                                        env.bind_expected(expr, expected, params);
                                    }
                                }
                            }
                        }
                        SetExpr::Select(sel) => {
                            let mut sel_env = env.child();
                            if let Some(w) = &src.with {
                                sel_env.analyze_with(w, params);
                            }
                            for twj in &sel.from {
                                sel_env.add_table_with_joins(twj, params);
                            }
                            for (i, item) in sel.projection.iter().enumerate() {
                                if let Some(col) = target_cols.get(i)
                                    && let SelectItem::UnnamedExpr(e)
                                    | SelectItem::ExprWithAlias { expr: e, .. }
                                    | SelectItem::ExprWithAliases { expr: e, .. } = item
                                {
                                    let expected = PgType::from_sql_type(meta.col_type(col));
                                    sel_env.bind_expected(e, expected, params);
                                }
                            }
                            if let Some(w) = &sel.selection {
                                let _ = sel_env.infer_expr(w, params);
                            }
                            if let Some(h) = &sel.having {
                                let _ = sel_env.infer_expr(h, params);
                            }
                        }
                        _ => {
                            let _ = env.analyze_query(src, params);
                        }
                    }
                }
                if let Some(OnInsert::OnConflict(oc)) = &ins.on
                    && let OnConflictAction::DoUpdate(du) = &oc.action
                {
                    for assign in &du.assignments {
                        if let Some(col) = assignment_col_opt(&assign.target) {
                            let expected = PgType::from_sql_type(meta.col_type(&col));
                            env.bind_expected(&assign.value, expected, params);
                        }
                    }
                    if let Some(w) = &du.selection {
                        let _ = env.infer_expr(w, params);
                    }
                }
                self.analyze_returning(&tbl, ins.returning.as_deref(), params)
            }
            Statement::Update(upd) => {
                let TableFactor::Table { name, alias, .. } = &upd.table.relation else {
                    return Vec::new();
                };
                let tbl = obj_name_last(name);
                let Some(meta) = self.catalog.tables.get(&tbl) else {
                    return Vec::new();
                };
                let mut env = self.child();
                let qual = alias
                    .as_ref()
                    .map(|a| ident_lower(&a.name))
                    .unwrap_or_else(|| tbl.clone());
                env.relations.push((Some(qual), Self::table_cols(meta)));
                if let Some(
                    UpdateTableFromKind::AfterSet(ts) | UpdateTableFromKind::BeforeSet(ts),
                ) = &upd.from
                {
                    for twj in ts {
                        env.add_table_with_joins(twj, params);
                    }
                }
                for assign in &upd.assignments {
                    if let Some(col) = assignment_col_opt(&assign.target) {
                        let expected = PgType::from_sql_type(meta.col_type(&col));
                        env.bind_expected(&assign.value, expected, params);
                    }
                }
                if let Some(w) = &upd.selection {
                    let _ = env.infer_expr(w, params);
                }
                env.analyze_returning(&tbl, upd.returning.as_deref(), params)
            }
            Statement::Delete(del) => {
                let from_tables = match &del.from {
                    FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t,
                };
                let mut env = self.child();
                for twj in from_tables {
                    env.add_table_with_joins(twj, params);
                }
                if let Some(using) = &del.using {
                    for twj in using {
                        env.add_table_with_joins(twj, params);
                    }
                }
                if let Some(w) = &del.selection {
                    let _ = env.infer_expr(w, params);
                }
                let first_tbl = from_tables.first().and_then(|twj| match &twj.relation {
                    TableFactor::Table { name, .. } => Some(obj_name_last(name)),
                    _ => None,
                });
                if let Some(tbl) = first_tbl {
                    env.analyze_returning(&tbl, del.returning.as_deref(), params)
                } else {
                    Vec::new()
                }
            }
            _ => Vec::new(),
        }
    }
}

pub fn analyze_stmt(catalog: &Catalog, stmt: &Statement, nparams: usize) -> AnalyzedStmt {
    let mut param_types = vec![PgType::Unknown; nparams];
    let mut env = TypeEnv::root(catalog);
    let output_cols = env.analyze_stmt_inner(stmt, &mut param_types);
    AnalyzedStmt {
        param_types,
        output_cols,
    }
}

pub fn analyze_query(catalog: &Catalog, q: &Query) -> TypedCols {
    let mut env = TypeEnv::root(catalog);
    env.analyze_query(q, &mut [])
}

pub fn analyze_returning(
    catalog: &Catalog,
    tbl: &str,
    returning: Option<&[SelectItem]>,
) -> TypedCols {
    let env = TypeEnv::root(catalog);
    env.analyze_returning(tbl, returning, &mut [])
}

fn func_arg_expr(arg: &FunctionArg) -> Option<&Expr> {
    match arg {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
        | FunctionArg::Named {
            arg: FunctionArgExpr::Expr(e),
            ..
        }
        | FunctionArg::ExprNamed {
            arg: FunctionArgExpr::Expr(e),
            ..
        } => Some(e),
        _ => None,
    }
}

fn placeholder_index(expr: &Expr) -> Option<usize> {
    match expr {
        Expr::Value(v) => match &v.value {
            ast::Value::Placeholder(s) => s
                .strip_prefix('$')
                .and_then(|n| n.parse::<usize>().ok())
                .filter(|&i| i >= 1),
            _ => None,
        },
        Expr::Nested(inner) => placeholder_index(inner),
        _ => None,
    }
}

fn set_param(params: &mut [PgType], idx_1: usize, ty: PgType) {
    if idx_1 >= 1 && idx_1 <= params.len() && !params[idx_1 - 1].is_known() && ty.is_known() {
        params[idx_1 - 1] = ty;
    }
}

fn assignment_col_opt(target: &AssignmentTarget) -> Option<String> {
    match target {
        AssignmentTarget::ColumnName(n) => Some(obj_name_last(n)),
        AssignmentTarget::Tuple(ns) => ns.first().map(obj_name_last),
    }
}
