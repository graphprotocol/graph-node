use graph::prelude::BlockNumber;
use graph::schema::AggregationInterval;
use sqlparser::ast::{
    AccessExpr, ArrayElemTypeDef, BinaryOperator, Cte, DataType, Expr, FunctionArg,
    FunctionArgExpr, FunctionArgumentClause, FunctionArguments, Ident, LimitClause, ObjectName,
    ObjectNamePart, Offset, Query, SetExpr, Statement, TableAlias, TableFactor, TableFunctionArgs,
    TypedString, Value, ValueWithSpan, VisitMut, VisitorMut, With,
};
use sqlparser::parser::Parser;
use std::fmt::Display;
use std::result::Result;
use std::{collections::HashSet, ops::ControlFlow};

use crate::block_range::{BLOCK_COLUMN, BLOCK_RANGE_COLUMN};
use crate::relational::Layout;

use super::constants::{ALLOWED_FUNCTIONS, SQL_DIALECT};

#[derive(thiserror::Error, Debug, PartialEq)]
pub enum Error {
    #[error("Unknown or unsupported function {0}")]
    UnknownFunction(String),
    #[error("Multi statement is not supported.")]
    MultiStatementUnSupported,
    #[error("Only SELECT query is supported.")]
    NotSelectQuery,
    #[error("Unknown table {0}")]
    UnknownTable(String),
    #[error("Unknown aggregation interval `{1}` for table {0}")]
    UnknownAggregationInterval(String, String),
    #[error("Invalid syntax for aggregation {0}")]
    InvalidAggregationSyntax(String),
    #[error("Only constant numbers are supported for LIMIT and OFFSET.")]
    UnsupportedLimitOffset,
    #[error("The limit of {0} is greater than the maximum allowed limit of {1}.")]
    UnsupportedLimit(u32, u32),
    #[error("The offset of {0} is greater than the maximum allowed offset of {1}.")]
    UnsupportedOffset(u32, u32),
    #[error("Qualified table names are not supported: {0}")]
    NoQualifiedTables(String),
    #[error("Row locking clauses are not supported.")]
    UnsupportedLockClause,
    #[error("Unsupported table expression.")]
    UnsupportedTableFactor,
    #[error("Unsupported literal expression.")]
    UnsupportedLiteral,
    #[error("Unsupported operator expression.")]
    UnsupportedOperator,
    #[error("Unsupported type modifier.")]
    UnsupportedTypeModifier,
    #[error("Unsupported data type.")]
    UnsupportedDataType,
    #[error("Internal error: {0}")]
    Internal(String),
}

/// A wrapper around table names that correctly handles quoted vs unquoted
/// comparisons of names
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TableName(String);

impl TableName {
    fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&Ident> for TableName {
    fn from(ident: &Ident) -> Self {
        let Ident {
            value,
            quote_style,
            span: _,
        } = ident;
        // Use quoted names verbatim, and normalize unquoted names to
        // lowercase
        match quote_style {
            Some(_) => Self(value.clone()),
            None => Self(value.to_ascii_lowercase()),
        }
    }
}

impl Display for TableName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Helper to track CTEs introduced by the main query or subqueries. Every
/// time we enter a query, we need to track a new set of CTEs which must be
/// discarded once we are done with that query. Otherwise, we might allow
/// access to forbidden tables with a query like `select *, (with pg_user as
/// (select 1) select 1) as one from pg_user`
#[derive(Default)]
struct CteStack {
    stack: Vec<HashSet<TableName>>,
}

impl CteStack {
    fn enter_query(&mut self) {
        self.stack.push(HashSet::new());
    }

    fn exit_query(&mut self) {
        self.stack.pop();
    }

    fn contains(&self, name: &TableName) -> bool {
        for entry in self.stack.iter().rev() {
            if entry.contains(name) {
                return true;
            }
        }
        false
    }

    fn clear(&mut self) {
        self.stack.clear();
    }

    fn add_cte(&mut self, cte: &Cte) -> ControlFlow<Error> {
        let Some(entry) = self.stack.last_mut() else {
            return ControlFlow::Break(Error::Internal("CTE stack is empty".into()));
        };
        entry.insert(TableName::from(&cte.alias.name));
        ControlFlow::Continue(())
    }

    fn add_ctes(&mut self, ctes: &[Cte]) -> ControlFlow<Error> {
        for cte in ctes {
            self.add_cte(cte)?;
        }
        ControlFlow::Continue(())
    }
}

pub struct Validator<'a> {
    layout: &'a Layout,
    ctes: CteStack,
    saved_withs: Vec<Option<With>>,
    block: BlockNumber,
    max_limit: u32,
    max_offset: u32,
}

impl<'a> Validator<'a> {
    pub fn new(layout: &'a Layout, block: BlockNumber, max_limit: u32, max_offset: u32) -> Self {
        Self {
            layout,
            ctes: Default::default(),
            saved_withs: Vec::new(),
            block,
            max_limit,
            max_offset,
        }
    }

    fn validate_function_name(&self, name: &ObjectName) -> ControlFlow<Error> {
        let name = name.to_string().to_ascii_lowercase();
        if ALLOWED_FUNCTIONS.contains(name.as_str()) {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(Error::UnknownFunction(name))
        }
    }

    fn validate_set_expr(&self, set_expr: &SetExpr) -> ControlFlow<Error> {
        match set_expr {
            SetExpr::Select(select) => {
                if select.into.is_some() || !select.optimizer_hints.is_empty() {
                    return ControlFlow::Break(Error::NotSelectQuery);
                }
                ControlFlow::Continue(())
            }
            SetExpr::Query(_) | SetExpr::Values(_) => ControlFlow::Continue(()),
            SetExpr::SetOperation { left, right, .. } => {
                self.validate_set_expr(left)?;
                self.validate_set_expr(right)
            }
            SetExpr::Table(_)
            | SetExpr::Insert(_)
            | SetExpr::Update(_)
            | SetExpr::Delete(_)
            | SetExpr::Merge(_) => ControlFlow::Break(Error::NotSelectQuery),
        }
    }

    fn validate_data_type(&self, data_type: &DataType) -> ControlFlow<Error> {
        match data_type {
            DataType::Regclass
            | DataType::Datetime64(_, _)
            | DataType::Table(_)
            | DataType::NamedTable { .. }
            | DataType::Struct(_, _)
            | DataType::Tuple(_)
            | DataType::Map(_, _)
            | DataType::Union(_)
            | DataType::Nested(_)
            | DataType::Nullable(_)
            | DataType::LowCardinality(_) => ControlFlow::Break(Error::UnsupportedDataType),
            DataType::Custom(name, modifiers) => {
                if name.0.len() != 1 {
                    return ControlFlow::Break(Error::UnsupportedDataType);
                }
                let type_name = match &name.0[0] {
                    ObjectNamePart::Identifier(ident) => TableName::from(ident),
                    ObjectNamePart::Function(_) => {
                        return ControlFlow::Break(Error::UnsupportedDataType);
                    }
                };
                let ty = type_name.as_str();
                if ty.starts_with("reg")
                    || ty.starts_with("_reg")
                    || matches!(ty, "aclitem" | "_aclitem")
                {
                    return ControlFlow::Break(Error::UnsupportedDataType);
                }
                if !modifiers
                    .iter()
                    .all(|m| !m.is_empty() && m.bytes().all(|b| b.is_ascii_digit()))
                {
                    return ControlFlow::Break(Error::UnsupportedTypeModifier);
                }
                ControlFlow::Continue(())
            }
            DataType::Array(elem) => match elem {
                ArrayElemTypeDef::None => ControlFlow::Continue(()),
                ArrayElemTypeDef::AngleBracket(inner)
                | ArrayElemTypeDef::SquareBracket(inner, _)
                | ArrayElemTypeDef::Parenthesis(inner) => self.validate_data_type(inner),
            },
            _ => ControlFlow::Continue(()),
        }
    }

    fn validate_table_alias(&self, alias: Option<&TableAlias>) -> ControlFlow<Error> {
        if let Some(alias) = alias {
            for col in &alias.columns {
                if let Some(data_type) = &col.data_type {
                    self.validate_data_type(data_type)?;
                }
            }
        }
        ControlFlow::Continue(())
    }

    pub fn validate_statements(&mut self, statements: &mut Vec<Statement>) -> Result<(), Error> {
        self.ctes.clear();
        self.saved_withs.clear();

        if statements.len() > 1 {
            return Err(Error::MultiStatementUnSupported);
        }

        if let ControlFlow::Break(error) = statements.visit(self) {
            return Err(error);
        }

        Ok(())
    }

    pub fn validate_limit_offset(&mut self, query: &mut Query) -> ControlFlow<Error> {
        let Query { limit_clause, .. } = query;

        let (limit, offset) = match limit_clause {
            None => return ControlFlow::Continue(()),
            Some(LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            }) => {
                if !limit_by.is_empty() {
                    return ControlFlow::Break(Error::UnsupportedLimitOffset);
                }
                (limit, offset)
            }
            Some(LimitClause::OffsetCommaLimit { .. }) => {
                // MySQL syntax not supported
                return ControlFlow::Break(Error::UnsupportedLimitOffset);
            }
        };

        if let Some(limit) = limit {
            match limit {
                Expr::Value(ValueWithSpan {
                    value: Value::Number(s, _),
                    span: _,
                }) => match s.parse::<u32>() {
                    Err(_) => return ControlFlow::Break(Error::UnsupportedLimitOffset),
                    Ok(limit) => {
                        if limit > self.max_limit {
                            return ControlFlow::Break(Error::UnsupportedLimit(
                                limit,
                                self.max_limit,
                            ));
                        }
                    }
                },
                _ => return ControlFlow::Break(Error::UnsupportedLimitOffset),
            }
        }

        if let Some(Offset { value, .. }) = offset {
            match value {
                Expr::Value(ValueWithSpan {
                    value: Value::Number(s, _),
                    span: _,
                }) => match s.parse::<u32>() {
                    Err(_) => return ControlFlow::Break(Error::UnsupportedLimitOffset),
                    Ok(offset) => {
                        if offset > self.max_offset {
                            return ControlFlow::Break(Error::UnsupportedOffset(
                                offset,
                                self.max_offset,
                            ));
                        }
                    }
                },
                _ => return ControlFlow::Break(Error::UnsupportedLimitOffset),
            }
        }
        ControlFlow::Continue(())
    }
}

impl VisitorMut for Validator<'_> {
    type Break = Error;

    fn pre_visit_statement(&mut self, statement: &mut Statement) -> ControlFlow<Self::Break> {
        match statement {
            Statement::Query(_) => ControlFlow::Continue(()),
            _ => ControlFlow::Break(Error::NotSelectQuery),
        }
    }

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.ctes.enter_query();

        if !query.locks.is_empty() {
            return ControlFlow::Break(Error::UnsupportedLockClause);
        }

        if query.for_clause.is_some() {
            return ControlFlow::Break(Error::NotSelectQuery);
        }

        self.validate_set_expr(&query.body)?;
        self.validate_limit_offset(query)?;

        // Validate CTEs in PostgreSQL's scoping order before visiting the main
        // query body. Detach `query.with` so the visitor does not traverse the
        // CTEs a second time, and restore it in `post_visit_query`.
        let with = query.with.take();
        if let Some(mut with) = with {
            if with.recursive {
                self.ctes.add_ctes(&with.cte_tables)?;
                for cte in &mut with.cte_tables {
                    self.validate_table_alias(Some(&cte.alias))?;
                    cte.visit(self)?;
                }
            } else {
                for cte in &mut with.cte_tables {
                    self.validate_table_alias(Some(&cte.alias))?;
                    cte.visit(self)?;
                    self.ctes.add_cte(cte)?;
                }
            }
            self.saved_withs.push(Some(with));
        } else {
            self.saved_withs.push(None);
        }

        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        query.with = self.saved_withs.pop().flatten();
        self.ctes.exit_query();
        ControlFlow::Continue(())
    }

    /// Invoked for any table factor in the AST.
    /// See [TableFactor::Table.args](sqlparser::ast::TableFactor::Table::args) for more details identifying a table function
    fn post_visit_table_factor(
        &mut self,
        table_factor: &mut TableFactor,
    ) -> ControlFlow<Self::Break> {
        /// Check whether `args` is a single string argument and return that
        /// string
        fn extract_string_arg(args: &[FunctionArg]) -> Option<String> {
            if args.len() != 1 {
                return None;
            }
            match &args[0] {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(ValueWithSpan {
                    value: Value::SingleQuotedString(s),
                    span: _,
                }))) => Some(s.clone()),
                _ => None,
            }
        }

        match table_factor {
            TableFactor::Table {
                name, args, alias, ..
            } => {
                self.validate_table_alias(alias.as_ref())?;

                if name.0.len() != 1 {
                    // We do not support schema qualified table names
                    return ControlFlow::Break(Error::NoQualifiedTables(name.to_string()));
                }
                let table_name = match &name.0[0] {
                    ObjectNamePart::Identifier(ident) => TableName::from(ident),
                    ObjectNamePart::Function(_) => {
                        return ControlFlow::Break(Error::NoQualifiedTables(name.to_string()));
                    }
                };

                // CTES override subgraph tables
                if self.ctes.contains(&table_name) && args.is_none() {
                    // Always emit explicit `AS` for aliased CTEs and quote unquoted `only`
                    // so PostgreSQL never parses `FROM only <ident>` as `FROM ONLY <relation>`.
                    if let Some(alias) = alias.as_mut() {
                        alias.explicit = true;
                    }
                    if table_name.as_str() == "only"
                        && let ObjectNamePart::Identifier(ident) = &mut name.0[0]
                        && ident.quote_style.is_none()
                    {
                        ident.value = table_name.as_str().to_string();
                        ident.quote_style = Some('"');
                    }
                    return ControlFlow::Continue(());
                }

                let table = match (self.layout.table(table_name.as_str()), args) {
                    (None, None) => {
                        return ControlFlow::Break(Error::UnknownTable(table_name.to_string()));
                    }
                    (Some(_), Some(_)) => {
                        // Table exists but has args, must be a function
                        return self.validate_function_name(name);
                    }
                    (None, Some(args)) => {
                        // Table does not exist but has args, is either an
                        // aggregation table in the form <name>(<interval>) or
                        // must be a function

                        if !self.layout.has_aggregation(table_name.as_str()) {
                            // Not an aggregation, must be a function
                            return self.validate_function_name(name);
                        }

                        let TableFunctionArgs { args, settings } = args;
                        if settings.is_some() {
                            // We do not support settings on aggregation tables
                            return ControlFlow::Break(Error::InvalidAggregationSyntax(
                                table_name.to_string(),
                            ));
                        }
                        let Some(intv) = extract_string_arg(args) else {
                            // Looks like an aggregation, but argument is not a single string
                            return ControlFlow::Break(Error::InvalidAggregationSyntax(
                                table_name.to_string(),
                            ));
                        };
                        let Some(intv) = intv.parse::<AggregationInterval>().ok() else {
                            return ControlFlow::Break(Error::UnknownAggregationInterval(
                                table_name.to_string(),
                                intv,
                            ));
                        };

                        let Some(table) = self.layout.aggregation_table(table_name.as_str(), intv)
                        else {
                            return self.validate_function_name(name);
                        };
                        table
                    }
                    (Some(table), None) => {
                        if !table.object.is_object_type() {
                            // Interfaces and aggregations can not be queried
                            // with the table name directly
                            return ControlFlow::Break(Error::UnknownTable(table_name.to_string()));
                        }
                        table
                    }
                };

                // Change 'from table [as alias]' to 'from (select {columns} from table) as alias'
                let columns = table
                    .columns
                    .iter()
                    .map(|column| column.name.quoted())
                    .collect::<Vec<_>>()
                    .join(", ");
                let query = if table.immutable {
                    format!(
                        "select {columns} from {} where {} <= {}",
                        table.qualified_name, BLOCK_COLUMN, self.block
                    )
                } else {
                    format!(
                        "select {columns} from {} where {} @> {}",
                        table.qualified_name, BLOCK_RANGE_COLUMN, self.block
                    )
                };
                let Statement::Query(subquery) = Parser::parse_sql(&SQL_DIALECT, &query)
                    .unwrap()
                    .pop()
                    .unwrap()
                else {
                    unreachable!();
                };
                let alias = alias.as_ref().map(|alias| alias.clone()).or_else(|| {
                    Some(TableAlias {
                        name: Ident::new(table.name.as_str()),
                        columns: vec![],
                        explicit: true,
                        at: None,
                    })
                });
                *table_factor = TableFactor::Derived {
                    lateral: false,
                    subquery,
                    alias,
                    sample: None,
                };
                ControlFlow::Continue(())
            }
            TableFactor::Function { name, alias, .. } => {
                self.validate_table_alias(alias.as_ref())?;
                self.validate_function_name(name)
            }
            TableFactor::Derived { alias, .. }
            | TableFactor::NestedJoin { alias, .. }
            | TableFactor::UNNEST { alias, .. } => self.validate_table_alias(alias.as_ref()),
            TableFactor::TableFunction { .. }
            | TableFactor::JsonTable { .. }
            | TableFactor::OpenJsonTable { .. }
            | TableFactor::Pivot { .. }
            | TableFactor::Unpivot { .. }
            | TableFactor::MatchRecognize { .. }
            | TableFactor::XmlTable { .. }
            | TableFactor::SemanticView { .. } => ControlFlow::Break(Error::UnsupportedTableFactor),
        }
    }

    /// Invoked for any expression that appears in the AST
    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        match expr {
            Expr::Function(function) => {
                self.validate_function_name(&function.name)?;
                if let FunctionArguments::List(list) = &function.args {
                    for clause in &list.clauses {
                        if let FunctionArgumentClause::JsonReturningClause(ret) = clause {
                            self.validate_data_type(&ret.data_type)?;
                        }
                    }
                }
                ControlFlow::Continue(())
            }
            Expr::Identifier(ident)
                if ident.quote_style.is_none()
                    && matches!(
                        ident.value.to_ascii_lowercase().as_str(),
                        "current_role" | "current_schema" | "system_user"
                    ) =>
            {
                ControlFlow::Break(Error::UnknownFunction(ident.value.to_ascii_lowercase()))
            }
            Expr::BinaryOp {
                op: BinaryOperator::PGCustomBinaryOperator(_) | BinaryOperator::Custom(_),
                ..
            } => ControlFlow::Break(Error::UnsupportedOperator),
            Expr::Prefixed { .. } => ControlFlow::Break(Error::UnsupportedLiteral),
            Expr::CompoundFieldAccess {
                root, access_chain, ..
            } => {
                for step in access_chain {
                    if let AccessExpr::Dot(Expr::Function(function)) = step {
                        return ControlFlow::Break(Error::UnknownFunction(format!(
                            "{}.{}",
                            root, function.name
                        )));
                    }
                }
                ControlFlow::Continue(())
            }
            Expr::Cast { data_type, .. } | Expr::TypedString(TypedString { data_type, .. }) => {
                self.validate_data_type(data_type)
            }
            Expr::Convert {
                data_type: Some(data_type),
                ..
            } => self.validate_data_type(data_type),
            _ => ControlFlow::Continue(()),
        }
    }

    fn pre_visit_value(&mut self, value: &mut ValueWithSpan) -> ControlFlow<Self::Break> {
        match &value.value {
            Value::Number(_, _)
            | Value::SingleQuotedString(_)
            | Value::EscapedStringLiteral(_)
            | Value::UnicodeStringLiteral(_)
            | Value::Boolean(_)
            | Value::Null => ControlFlow::Continue(()),
            Value::DollarQuotedString(dqs) => {
                let valid_tag = match &dqs.tag {
                    None => true,
                    Some(tag) => {
                        let mut chars = tag.chars();
                        chars
                            .next()
                            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
                    }
                };
                let delim = match &dqs.tag {
                    Some(tag) => format!("${tag}$"),
                    None => "$$".to_string(),
                };
                if !valid_tag || dqs.value.contains(&delim) {
                    return ControlFlow::Break(Error::UnsupportedLiteral);
                }
                ControlFlow::Continue(())
            }
            Value::TripleSingleQuotedString(_)
            | Value::TripleDoubleQuotedString(_)
            | Value::SingleQuotedByteStringLiteral(_)
            | Value::DoubleQuotedByteStringLiteral(_)
            | Value::TripleSingleQuotedByteStringLiteral(_)
            | Value::TripleDoubleQuotedByteStringLiteral(_)
            | Value::SingleQuotedRawStringLiteral(_)
            | Value::DoubleQuotedRawStringLiteral(_)
            | Value::TripleSingleQuotedRawStringLiteral(_)
            | Value::TripleDoubleQuotedRawStringLiteral(_)
            | Value::NationalStringLiteral(_)
            | Value::QuoteDelimitedStringLiteral(_)
            | Value::NationalQuoteDelimitedStringLiteral(_)
            | Value::HexStringLiteral(_)
            | Value::DoubleQuotedString(_)
            | Value::Placeholder(_) => ControlFlow::Break(Error::UnsupportedLiteral),
        }
    }
}
