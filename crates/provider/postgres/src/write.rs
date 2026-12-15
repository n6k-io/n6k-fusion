//! Writes to Postgres tables, each as one statement in the client's transaction.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Int32Type};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::Expr;
use tokio_postgres::types::{ToSql, Type};

use n6k_fusion_core::database::DirectWriter;
use crate::sql::{can_fail, quoted, row_expression};
use crate::connector::Connector;
use crate::transaction::Transaction;
use crate::types::{Column as Served, Encoded, Tables, arrow_schema, encode};
use n6k_fusion_core::transaction::Transactions;
use n6k_fusion_core::visible::typed;

/// What a change calls the row it is on.
const ROW: &str = "n6k_row";

pub struct PostgresWriter {
    pub connector: Arc<Connector>,
    pub tables: Arc<Tables>,
    /// Names the served database among the client transaction's.
    pub database: String,
    pub schema: String,
    pub table: String,
}

impl PostgresWriter {
    fn columns(&self) -> Result<&Vec<Served>> {
        self.tables
            .get(&(self.schema.clone(), self.table.clone()))
            .ok_or_else(|| DataFusionError::Plan(format!("{}.{} is not served", self.schema, self.table)))
    }

    fn column(&self, name: &str) -> Result<&Served> {
        self.columns()?
            .iter()
            .find(|c| c.name == name)
            .ok_or_else(|| DataFusionError::Plan(format!("{}.{} has no column {name:?}", self.schema, self.table)))
    }

    /// `expr` on the row called `name`.
    fn on_row(&self, expr: &Expr, name: &str) -> Result<String> {
        let columns = self.columns()?;
        row_expression(&typed(expr, &arrow_schema(columns))?, name, columns)
    }

    /// The `WHERE` of a change. Postgres runs the parts of an `AND` in an order of its own, and an error from
    /// a client's part can tell of a row it may not reach, so a part that can fail waits for the rest.
    fn rows(&self, condition: Option<&Expr>, reachable: &[Expr]) -> Result<String> {
        let reachable = reachable.iter().map(|e| self.on_row(e, ROW)).collect::<Result<Vec<_>>>()?.join(" AND ");
        let Some(condition) = condition else {
            return Ok(if reachable.is_empty() { reachable } else { format!(" WHERE {reachable}") });
        };
        let columns = self.columns()?;
        let can_fail = can_fail(&typed(condition, &arrow_schema(columns))?, columns)?;
        let condition = self.on_row(condition, ROW)?;
        Ok(match (reachable.is_empty(), can_fail) {
            (true, _) => format!(" WHERE {condition}"),
            (false, false) => format!(" WHERE {reachable} AND {condition}"),
            (false, true) => format!(" WHERE CASE WHEN {reachable} THEN {condition} ELSE FALSE END"),
        })
    }

    /// Runs `sql`, whose rows say whether each row written keeps to the policy; `None` if one does not.
    async fn run(&self, transactions: &Transactions, sql: &str, params: &[Encoded]) -> Result<Option<usize>> {
        let types: Vec<Type> = params.iter().map(|p| p.data_type.clone()).collect();
        let values: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| p as _).collect();
        let transaction = Transaction::of(transactions, &self.database, &self.connector);
        let rows = transaction
            .run(async |client| {
                let statement = client.prepare_typed(sql, &types).await?;
                client.query(&statement, &values).await
            })
            .await?;
        let keeps = rows.iter().all(|row| row.get::<_, Option<bool>>(0) == Some(true));
        Ok(keeps.then_some(rows.len()))
    }
}

#[async_trait]
impl DirectWriter for PostgresWriter {
    async fn insert(
        &self,
        transactions: &Transactions,
        batches: &[RecordBatch],
        policy: Option<&Expr>,
    ) -> Result<Option<usize>> {
        let Some(first) = batches.first() else {
            return Ok(Some(0));
        };
        let rows = concat_batches(&first.schema(), batches)?;
        if rows.num_rows() == 0 {
            return Ok(Some(0));
        }
        let mut insert = Insert::new(rows.num_rows())?;
        let schema = rows.schema();
        let mut names = Vec::new();
        for (field, values) in schema.fields().iter().zip(rows.columns()) {
            let column = self.column(field.name())?;
            names.push(quoted(&column.name));
            insert
                .column(&column.pg_type, values.as_ref())
                .map_err(|e| DataFusionError::Execution(format!("column {:?}: {e}", column.name)))?;
        }
        let keeps = match policy {
            Some(policy) => self.on_row(policy, "n6k_new")?,
            None => "TRUE".to_owned(),
        };
        let sql = format!(
            "INSERT INTO {}.{} AS n6k_new ({}) {} RETURNING {keeps}",
            quoted(&self.schema),
            quoted(&self.table),
            names.join(", "),
            insert.select(),
        );
        self.run(transactions, &sql, &insert.params).await
    }

    async fn update(
        &self,
        transactions: &Transactions,
        set: &[(String, Expr)],
        condition: Option<&Expr>,
        reachable: &[Expr],
        policy: Option<&Expr>,
    ) -> Result<Option<usize>> {
        let mut values = Vec::new();
        for (name, value) in set {
            let column = self.column(name)?;
            values.push(format!("{} = {}::{}", quoted(name), self.on_row(value, ROW)?, column.pg_type));
        }
        let keeps = match policy {
            Some(policy) => self.on_row(policy, ROW)?,
            None => "TRUE".to_owned(),
        };
        let sql = format!(
            "UPDATE {}.{} AS {ROW} SET {}{} RETURNING {keeps}",
            quoted(&self.schema),
            quoted(&self.table),
            values.join(", "),
            self.rows(condition, reachable)?,
        );
        self.run(transactions, &sql, &[]).await
    }

    async fn delete(
        &self,
        transactions: &Transactions,
        condition: Option<&Expr>,
        reachable: &[Expr],
    ) -> Result<usize> {
        let (schema, table) = (quoted(&self.schema), quoted(&self.table));
        let sql = format!("DELETE FROM {schema}.{table} AS {ROW}{}", self.rows(condition, reachable)?);
        let deleted = Transaction::of(transactions, &self.database, &self.connector)
            .run(async |client| client.execute(&sql, &[]).await)
            .await?;
        Ok(deleted as usize)
    }
}

/// The rows of an INSERT as a `SELECT` over arrays, one a column: a statement's size does not grow with
/// its rows, so its constraints see them all at once.
struct Insert {
    params: Vec<Encoded>,
    /// Columns of `v`, the rows: `r` numbers them.
    names: Vec<String>,
    arrays: Vec<String>,
    items: Vec<String>,
    joins: String,
}

impl Insert {
    fn new(rows: usize) -> Result<Self> {
        let numbers = i32::try_from(rows).map_err(|_| DataFusionError::Execution("too many rows".to_owned()))?;
        let mut insert = Self {
            params: Vec::new(),
            names: vec!["r".to_owned()],
            arrays: Vec::new(),
            items: Vec::new(),
            joins: String::new(),
        };
        let numbers = datafusion::arrow::array::PrimitiveArray::<Int32Type>::from_iter_values(0..numbers);
        let numbers = insert.param(&numbers).map_err(DataFusionError::Execution)?;
        insert.arrays.push(numbers);
        Ok(insert)
    }

    fn param(&mut self, values: &dyn Array) -> Result<String, String> {
        self.params.push(encode(values)?);
        Ok(format!("${}", self.params.len()))
    }

    fn column(&mut self, pg_type: &str, values: &dyn Array) -> Result<(), String> {
        let n = self.names.len();
        self.names.push(format!("c{n}"));
        if !matches!(values.data_type(), DataType::List(_)) {
            let array = self.param(values)?;
            self.arrays.push(array);
            self.items.push(format!("v.c{n}::{pg_type}"));
            return Ok(());
        }
        // `unnest` flattens arrays of arrays, so lists go as their elements and the rows those are from.
        let lists = values.as_list::<i32>();
        let present = datafusion::arrow::array::BooleanArray::from_iter(
            (0..lists.len()).map(|i| lists.is_valid(i).then_some(true)),
        );
        let present = self.param(&present)?;
        self.arrays.push(present);
        let mut rows = Vec::new();
        let mut elements = Vec::new();
        for i in (0..lists.len()).filter(|&i| lists.is_valid(i)) {
            let list = lists.value(i);
            rows.extend(std::iter::repeat_n(i as i32, list.len()));
            elements.push(list);
        }
        let elements: Vec<&dyn Array> = elements.iter().map(AsRef::as_ref).collect();
        let elements = if elements.is_empty() {
            lists.values().slice(0, 0)
        } else {
            datafusion::arrow::compute::concat(&elements).map_err(|e| e.to_string())?
        };
        let rows = self.param(&datafusion::arrow::array::Int32Array::from(rows))?;
        let elements = self.param(elements.as_ref())?;
        self.joins += &format!(
            " LEFT JOIN (SELECT r, array_agg(e ORDER BY i) AS items \
             FROM unnest({rows}, {elements}) WITH ORDINALITY AS u(r, e, i) GROUP BY r) AS l{n} ON l{n}.r = v.r"
        );
        self.items.push(format!("CASE WHEN v.c{n} THEN coalesce(l{n}.items, '{{}}') END::{pg_type}"));
        Ok(())
    }

    fn select(&self) -> String {
        format!(
            "SELECT {} FROM unnest({}) AS v({}){} ORDER BY v.r",
            self.items.join(", "),
            self.arrays.join(", "),
            self.names.join(", "),
            self.joins,
        )
    }
}
