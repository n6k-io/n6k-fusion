//! Relations and expressions, as SQL.

use n6k_fusion_common::functions;
use n6k_fusion_common::types::{Type, TypeError};
use n6k_fusion_common::typing::{
    Aggregate, Bound, Column, Compare, Expr, Is, Join, Key, MANY_ROWS, Node, Relation, Set, Side, Window,
};
use n6k_fusion_protocol::provider::{Error, ROW_ID};

use crate::{Dialect, Granting, Params, ROW, Served, unsupported};

pub struct Renderer<'a, D: Dialect, G> {
    of: &'a Granting<'a, D>,
    pub params: &'a mut Params<G>,
    /// Rows a client may not see are dropped before anything else runs. A database otherwise orders the parts of a
    /// `WHERE` itself, and an error from a client's part can tell of such a row. It costs the client's part its indexes,
    /// so only where something can fail.
    fence: bool,
    names: usize,
    in_union: bool,
    /// What each column of the queries this one is within is called, the nearest last.
    outer: Vec<Vec<String>>,
    /// What each may be read as where it writes now.
    ctes: Vec<(u64, String)>,
}

/// What follows `FROM`, and what each of its columns is called there.
struct From {
    sql: String,
    columns: Vec<String>,
}

/// The longest SQL, in bytes, that is written again beside itself. Nested, it would double each time.
const REPEATED: usize = 1 << 20;

fn repeated<D: Dialect>(sql: String) -> Result<String, Error> {
    if sql.len() > REPEATED { unsupported::<D, _>("so long a condition") } else { Ok(sql) }
}

/// Of no items, a `NULL` that nothing reads: not every database takes a `SELECT` of none.
fn select<D: Dialect>(items: &[String]) -> String {
    if items.is_empty() {
        return if D::UNNAMED { "SELECT NULL".to_owned() } else { format!("SELECT NULL AS {}", column::<D>(0)) };
    }
    let items: Vec<String> =
        items.iter().enumerate().map(|(i, item)| format!("{item} AS {}", column::<D>(i))).collect();
    format!("SELECT {}", items.join(", "))
}

/// What a query calls its column `at`.
fn column<D: Dialect>(at: usize) -> String {
    D::quoted(&format!("c{at}"))
}

/// Of the query called `name`, which is quoted.
fn columns_of<D: Dialect>(name: &str, count: usize) -> Vec<String> {
    (0..count).map(|i| format!("{name}.{}", column::<D>(i))).collect()
}

/// Whether what is held of `column` is its own value, which only its database reads.
fn is_raw(column: &Column) -> bool {
    matches!(column.unread.as_ref().map(|unread| &unread.error), Some(TypeError::AtSource(_)))
}

/// Of one of the `conjuncts` of a join.
fn is_never_null(part: &Expr) -> bool {
    matches!(part.is, Is::Compare(Compare::NotDistinct | Compare::Distinct, _))
}

/// The parts of `on` that must all hold.
fn conjuncts(on: &Expr) -> Vec<&Expr> {
    match &on.is {
        Is::And(all) => all.iter().flat_map(conjuncts).collect(),
        _ => vec![on],
    }
}

fn truth<D: Dialect>(is: bool) -> &'static str {
    match (D::BIT, is) {
        (None, true) => "TRUE",
        (None, false) => "FALSE",
        (Some(_), true) => "(1 = 1)",
        (Some(_), false) => "(1 = 0)",
    }
}

/// `condition`, as a value. With `is_told`, it is never NULL.
fn value_of<D: Dialect>(condition: String, is_told: bool) -> Result<String, Error> {
    Ok(match D::BIT {
        None => condition,
        Some(bit) if is_told => format!("CAST(CASE WHEN {condition} THEN 1 ELSE 0 END AS {bit})"),
        Some(bit) => {
            repeated::<D>(format!("CAST(CASE WHEN {condition} THEN 1 WHEN NOT {condition} THEN 0 END AS {bit})"))?
        }
    })
}

/// Whether `expr` is written as a condition, and not as a value.
fn is_condition(expr: &Expr) -> bool {
    matches!(
        expr.is,
        Is::Compare(..)
            | Is::And(_)
            | Is::Or(_)
            | Is::Not(_)
            | Is::IsNull(_)
            | Is::Like { .. }
            | Is::In { .. }
            | Is::Exists(_)
            | Is::Within { .. }
    )
}

/// Whether a condition is never NULL.
fn is_told(expr: &Expr) -> bool {
    match &expr.is {
        Is::IsNull(_) | Is::Exists(_) | Is::Compare(Compare::Distinct | Compare::NotDistinct, _) => true,
        Is::And(_) | Is::Or(_) | Is::Not(_) => expr.parts().into_iter().all(is_told),
        _ => false,
    }
}

fn is_constant(expr: &Expr) -> bool {
    match &expr.is {
        Is::Null | Is::Constant(_) => true,
        Is::Column(_)
        | Is::Outer { .. }
        | Is::Scalar(_)
        | Is::Exists(_)
        | Is::Within { .. }
        | Is::Aggregate(_)
        | Is::Window(_) => false,
        _ => {
            let parts = expr.parts();
            !parts.is_empty() && parts.into_iter().all(is_constant)
        }
    }
}

/// `left` and `right`, compared.
fn compared<D: Dialect>(how: Compare, left: &str, right: &str, of: [&Type; 2]) -> Result<String, Error> {
    let is_equality = matches!(how, Compare::Equal | Compare::NotEqual | Compare::Distinct | Compare::NotDistinct);
    if !is_equality && !of.into_iter().all(D::sorts) {
        return unsupported::<D, _>(format!("a comparison of {} by its order", of[0]));
    }
    let sql = D::compare(how, left, right, of);
    if of.into_iter().any(D::pads) { repeated::<D>(sql) } else { Ok(sql) }
}

impl<'a, D: Dialect, G> Renderer<'a, D, G> {
    pub fn new(of: &'a Granting<'a, D>, params: &'a mut Params<G>, fence: bool) -> Self {
        Self { of, params, fence, names: 0, in_union: false, outer: Vec::new(), ctes: Vec::new() }
    }

    fn name(&mut self) -> String {
        self.names += 1;
        D::quoted(&format!("q{}", self.names))
    }

    fn fence(&self) -> Result<&'static str, Error> {
        if D::FENCES { Ok(D::fence()) } else { unsupported::<D, _>("what could fail on a row that is hidden") }
    }

    fn from(&mut self, relation: &Relation) -> Result<From, Error> {
        let sql = self.inner(relation)?;
        let name = self.name();
        Ok(From { sql: format!("({sql}) AS {name}"), columns: columns_of::<D>(&name, relation.columns.len()) })
    }

    /// As `relation`, within another query.
    fn inner(&mut self, relation: &Relation) -> Result<String, Error> {
        match &relation.node {
            Node::Sort { .. } if !D::NESTS => unsupported::<D, _>("an ORDER BY of a query within another"),
            Node::With { .. } if !D::NESTS => unsupported::<D, _>("a WITH of a query within another"),
            _ => self.relation(relation),
        }
    }

    /// A `SELECT` of `c0, c1, …`. Of a column not read as it is, its own value.
    pub fn relation(&mut self, relation: &Relation) -> Result<String, Error> {
        Ok(match &relation.node {
            Node::Table { schema, name, columns } => self.table(schema, name, columns)?,
            Node::Values(rows) => self.values(rows, &relation.columns)?,
            Node::Project { input, exprs } => {
                let from = self.from(input)?;
                let items = self.exprs(exprs, &from.columns)?;
                format!("{} FROM {}", select::<D>(&items), from.sql)
            }
            Node::Filter { input, condition } => self.filtered(input, condition, "")?,
            Node::Granted { input, condition } => self.filtered(input, condition, self.fence()?)?,
            Node::Sort { input, keys } => {
                let (sql, _) = self.sorted(input, keys)?;
                if self.in_union { sql + D::in_order() } else { sql }
            }
            Node::Fetch { input, count, skip } => {
                // A database may drop the order of a query within another.
                let (input, keys) = match &input.node {
                    Node::Sort { input, keys } => (input, &keys[..]),
                    _ => (input, &[][..]),
                };
                if D::limit(*count, *skip, true).is_none() {
                    let from = self.from(input)?;
                    return Ok(format!("{} FROM {} WHERE {}", select::<D>(&from.columns), from.sql, truth::<D>(false)));
                }
                let (sql, is_ordered) = self.sorted(input, keys)?;
                sql + &D::limit(*count, *skip, is_ordered).unwrap_or_default()
            }
            Node::Aggregate { input, keys, measures } if !D::ORDINALS && !keys.is_empty() => {
                self.grouped(input, keys, measures)?
            }
            Node::Aggregate { input, keys, measures } => {
                let from = self.from(input)?;
                let mut items = self.exprs(keys, &from.columns)?;
                items.extend(self.exprs(measures, &from.columns)?);
                if items.is_empty() {
                    let name = if D::UNNAMED { String::new() } else { format!(" AS {}", column::<D>(0)) };
                    return Ok(format!("SELECT count(*){name} FROM {}", from.sql));
                }
                let mut sql = format!("{} FROM {}", select::<D>(&items), from.sql);
                if !keys.is_empty() {
                    let places: Vec<String> = (1..=keys.len()).map(|i| i.to_string()).collect();
                    sql += &format!(" GROUP BY {}", places.join(", "));
                }
                sql
            }
            Node::Join { kind, left, right, on } => self.join(*kind, left, right, on.as_ref())?,
            Node::Set { of, all, inputs } => {
                if *all && !D::SET_ALL && !matches!(of, Set::Union) {
                    return unsupported::<D, _>("an INTERSECT ALL or EXCEPT ALL");
                }
                let mut columns = inputs.iter().flat_map(|input| &input.columns);
                if let Some(column) = columns.find(|column| !*all && D::pads(&column.of)) {
                    return unsupported::<D, _>(format!("a UNION, INTERSECT or EXCEPT of {}", column.of));
                }
                let mut parts = Vec::new();
                let was_in_union = std::mem::replace(&mut self.in_union, *all && matches!(of, Set::Union));
                for input in inputs {
                    let mut from = self.from(input)?;
                    for (sql, _) in from.columns.iter_mut().zip(&input.columns).filter(|(_, c)| is_raw(c)) {
                        *sql = D::null_or_empty(sql);
                    }
                    parts.push(format!("({} FROM {})", select::<D>(&from.columns), from.sql));
                }
                self.in_union = was_in_union;
                let of = match of {
                    Set::Union => "UNION",
                    Set::Intersect => "INTERSECT",
                    Set::Except => "EXCEPT",
                };
                parts.join(&format!(" {of}{} ", if *all { " ALL" } else { "" }))
            }
            Node::With { number, definition, body } => {
                let definition = self.inner(definition)?;
                let name = self.name();
                self.ctes.push((*number, name.clone()));
                let body = self.from(body);
                self.ctes.pop();
                let From { sql, columns } = body?;
                format!("WITH {name} AS {}({definition}) {} FROM {sql}", D::once(), select::<D>(&columns))
            }
            Node::Cte(number) => {
                let cte = self.ctes.iter().rev().find(|(of, _)| of == number).map(|(_, name)| name.clone());
                let cte = cte.ok_or_else(|| Error::invalid("a CTE is read outside its body"))?;
                let name = self.name();
                format!("{} FROM {cte} AS {name}", select::<D>(&columns_of::<D>(&name, relation.columns.len())))
            }
        })
    }

    fn filtered(&mut self, input: &Relation, condition: &Expr, fence: &str) -> Result<String, Error> {
        let from = self.from(input)?;
        let condition = self.condition(condition, &from.columns)?;
        Ok(format!("{} FROM {} WHERE {condition}{fence}", select::<D>(&from.columns), from.sql))
    }

    /// And whether it ends in an `ORDER BY`.
    fn sorted(&mut self, input: &Relation, keys: &[Key]) -> Result<(String, bool), Error> {
        let from = self.from(input)?;
        let keys = self.keys(keys, &from.columns)?;
        let order = if keys.is_empty() { String::new() } else { format!(" ORDER BY {}", keys.join(", ")) };
        Ok((format!("{} FROM {}{order}", select::<D>(&from.columns), from.sql), !keys.is_empty()))
    }

    /// By columns of a query within, which are the `keys` and then those of `input`.
    fn grouped(&mut self, input: &Relation, keys: &[Expr], measures: &[Expr]) -> Result<String, Error> {
        let from = self.from(input)?;
        let mut items = self.exprs(keys, &from.columns)?;
        items.extend(from.columns);
        let name = self.name();
        let columns = columns_of::<D>(&name, items.len());
        let (groups, columns) = columns.split_at(keys.len());
        let within = format!("({} FROM {}) AS {name}", select::<D>(&items), from.sql);
        let by: Vec<String> = groups.iter().zip(keys).flat_map(|(group, key)| D::group_keys(group, &key.of)).collect();
        let items = [groups, &self.exprs(measures, columns)?].concat();
        Ok(format!("{} FROM {within} GROUP BY {}", select::<D>(&items), by.join(", ")))
    }

    /// Of the rows the client may see.
    fn table(&mut self, schema: &str, name: &str, columns: &[String]) -> Result<String, Error> {
        let missing = || Error::refused(format!("the table {:?}", [schema, name]));
        let table = self.of.table(schema, name).ok_or_else(missing)?;
        let granted = self.of.grants.get(schema, name, "select").ok_or_else(missing)?;
        let mut items = Vec::new();
        for column in columns {
            let own = table.columns.iter().find(|own| own.name() == column);
            items.push(match own {
                Some(own) if own.is_supported() => D::served_column(ROW, own),
                Some(own) => format!("{ROW}.{}", D::quoted(own.name())),
                None if column == ROW_ID && table.row_ids => D::row_id(ROW),
                None => return Err(missing()),
            });
        }
        let mut sql = format!("{} FROM {}.{} AS {ROW}", select::<D>(&items), D::quoted(schema), D::quoted(name));
        if let Some(filter) = &granted.filter {
            let fence = if self.fence { self.fence()? } else { "" };
            sql += &format!(" WHERE {}{fence}", filter.write::<D, G>(self.params));
        }
        Ok(sql)
    }

    fn values(&mut self, rows: &[Vec<Expr>], columns: &[Column]) -> Result<String, Error> {
        let nulls = || columns.iter().map(|column| D::null(&column.of)).collect::<Vec<_>>();
        if rows.is_empty() {
            let none = self.name();
            let one = D::values(&[vec!["1".to_owned()]], &[D::quoted("n")], &none);
            return Ok(format!("{} FROM {one} WHERE {}", select::<D>(&nulls()), truth::<D>(false)));
        }
        if columns.is_empty() {
            let name = self.name();
            let ones = vec![vec!["1".to_owned()]; rows.len()];
            return Ok(format!("{} FROM {}", select::<D>(&[]), D::values(&ones, &[D::quoted("n")], &name)));
        }
        let rows = rows.iter().map(|row| self.exprs(row, &[])).collect::<Result<Vec<_>, _>>()?;
        let name = self.name();
        let names: Vec<String> = (0..columns.len()).map(column::<D>).collect();
        let columns = columns_of::<D>(&name, columns.len());
        Ok(format!("{} FROM {}", select::<D>(&columns), D::values(&rows, &names, &name)))
    }

    fn join(&mut self, kind: Join, left: &Relation, right: &Relation, on: Option<&Expr>) -> Result<String, Error> {
        if let Join::Single { any } = kind {
            return self.single(any, left, right, on);
        }
        let width = left.columns.len();
        let (left, right) = (self.from(left)?, self.from(right)?);
        let both = [&left.columns[..], &right.columns].concat();
        let (side, kept, other) = match kind {
            Join::Semi(side) | Join::Anti(side) | Join::Mark(side) => match side {
                Side::Left => (side, &left, &right),
                Side::Right => (side, &right, &left),
            },
            Join::Inner | Join::Left | Join::Right | Join::Full | Join::Single { .. } => {
                let equal =
                    |on: &Expr| conjuncts(on).iter().any(|part| matches!(part.is, Is::Compare(Compare::Equal, _)));
                if kind == Join::Full && (!D::FULL_JOIN || !on.is_some_and(equal)) {
                    return unsupported::<D, _>("this FULL JOIN");
                }
                let how = match kind {
                    Join::Left => "LEFT",
                    Join::Right => "RIGHT",
                    Join::Full => "FULL",
                    _ => "INNER",
                };
                let on = on.map_or_else(|| Ok(truth::<D>(true).to_owned()), |on| self.condition(on, &both))?;
                return Ok(format!("{} FROM {} {how} JOIN {} ON {on}", select::<D>(&both), left.sql, right.sql));
            }
        };
        let is_kept = |at: usize| (at < width) == (side == Side::Left);
        let meets = match on {
            None => format!("EXISTS (SELECT 1 FROM {})", other.sql),
            Some(on) => self.meets(kind, on, &both, &is_kept, &other.sql)?,
        };
        let (kept, columns) = (&kept.sql, &kept.columns);
        Ok(match kind {
            Join::Semi(_) => format!("{} FROM {kept} WHERE {meets}", select::<D>(columns)),
            Join::Anti(_) => format!("{} FROM {kept} WHERE NOT ({meets})", select::<D>(columns)),
            _ => {
                let is_told = on.is_none_or(|on| conjuncts(on).into_iter().all(is_never_null));
                let mark = value_of::<D>(format!("({meets})"), is_told)?;
                format!("{} FROM {kept}", select::<D>(&[&columns[..], &[mark]].concat()))
            }
        })
    }

    /// Whether a row meets one of `other`. For a mark, NULL where no row is met and one may be, as `IN` is.
    fn meets(
        &mut self,
        kind: Join,
        on: &Expr,
        both: &[String],
        is_kept: &dyn Fn(usize) -> bool,
        other: &str,
    ) -> Result<String, Error> {
        let parts = conjuncts(on);
        let never_null = |part: &&Expr| is_never_null(part);
        if !matches!(kind, Join::Mark(_)) || parts.iter().all(never_null) {
            return Ok(format!("EXISTS (SELECT 1 FROM {other} WHERE {})", self.condition(on, both)?));
        }
        if !D::IN_SUBQUERY {
            return unsupported::<D, _>("this IN of a subquery");
        }
        // What a database can look up, where that is all that could be NULL.
        let unsure: Vec<&&Expr> = parts.iter().filter(|part| !never_null(part)).collect();
        if let [Expr { is: Is::Compare(Compare::Equal, two), .. }] = unsure[..] {
            let of_kept = |expr: &Expr| match expr.is {
                Is::Column(at) => Some(is_kept(at)),
                _ => None,
            };
            let ordered = match (of_kept(&two[0]), of_kept(&two[1])) {
                _ if two.iter().any(|one| D::pads(&one.of)) => None,
                (Some(true), Some(false)) => Some((&two[0], &two[1])),
                (Some(false), Some(true)) => Some((&two[1], &two[0])),
                _ => None,
            };
            if let Some((value, found)) = ordered {
                let (value, found) = (self.expr(value, both)?, self.expr(found, both)?);
                let rest = parts.iter().filter(|part| never_null(part));
                let rest = rest.map(|part| self.condition(part, both)).collect::<Result<Vec<_>, _>>()?;
                let rest = if rest.is_empty() { String::new() } else { format!(" WHERE {}", rest.join(" AND ")) };
                return Ok(format!("{value} IN (SELECT {found} FROM {other}{rest})"));
            }
        }
        let is = if D::BIT.is_some() { "1" } else { "TRUE" };
        Ok(format!("{is} = ANY (SELECT {} FROM {other})", self.expr(on, both)?))
    }

    /// The left rows are numbered, and how many of each number there are is counted.
    fn single(&mut self, any: bool, left: &Relation, right: &Relation, on: Option<&Expr>) -> Result<String, Error> {
        if !D::UNORDERED_NUMBERS {
            return unsupported::<D, _>("a join of at most one row");
        }
        let from = self.from(left)?;
        let numbered = self.name();
        let whole = select::<D>(&from.columns);
        let (n, k) = (D::quoted("n"), D::quoted("k"));
        let left_sql = format!("({whole}, row_number() OVER () AS {n} FROM {}) AS {numbered}", from.sql);
        let right_from = self.from(right)?;
        let both = [columns_of::<D>(&numbered, left.columns.len()), right_from.columns].concat();
        let on = on.map_or_else(|| Ok("TRUE".to_owned()), |on| self.expr(on, &both))?;
        let counts = if any { "row_number()" } else { "count(*)" };
        let met = format!(
            "{}, {counts} OVER (PARTITION BY {numbered}.{n}) AS {k} FROM {left_sql} LEFT JOIN {} ON {on}",
            select::<D>(&both),
            right_from.sql
        );
        let name = self.name();
        let k = format!("{name}.{k}");
        let holds = match any {
            true => format!("{k} = 1"),
            false => {
                let fails = D::fails(MANY_ROWS, &k);
                let fails = fails.map_or_else(|| unsupported::<D, _>("a subquery used as a value"), Ok)?;
                format!("CASE WHEN {k} > 1 THEN {fails} ELSE TRUE END")
            }
        };
        Ok(format!("{} FROM ({met}) AS {name} WHERE {holds}", select::<D>(&columns_of::<D>(&name, both.len()))))
    }

    fn keys(&mut self, keys: &[Key], columns: &[String]) -> Result<Vec<String>, Error> {
        let (mut written, mut seen) = (Vec::new(), Vec::new());
        for Key { expr, descending, nulls_first } in keys {
            if !D::CONSTANT_KEYS && is_constant(expr) {
                continue;
            }
            if !D::sorts(&expr.of) {
                return unsupported::<D, _>(format!("an ORDER BY of {}", expr.of));
            }
            let sql = self.expr(expr, columns)?;
            if !D::CONSTANT_KEYS {
                if seen.contains(&sql) {
                    continue;
                }
                seen.push(sql.clone());
            }
            written.push(D::sort_key(&sql, *descending, *nulls_first));
        }
        Ok(written)
    }

    fn exprs(&mut self, exprs: &[Expr], columns: &[String]) -> Result<Vec<String>, Error> {
        exprs.iter().map(|expr| self.expr(expr, columns)).collect()
    }

    fn within(&mut self, relation: &Relation, columns: &[String]) -> Result<String, Error> {
        self.outer.push(columns.to_vec());
        let sql = self.inner(relation);
        self.outer.pop();
        sql
    }

    /// `expr`, a value over the row whose columns are called `columns`. It is one operand of whatever it is put in.
    pub fn expr(&mut self, expr: &Expr, columns: &[String]) -> Result<String, Error> {
        let sql = self.own(expr, columns)?;
        if is_condition(expr) { value_of::<D>(sql, is_told(expr)) } else { Ok(sql) }
    }

    /// As `expr`, a condition.
    fn condition(&mut self, expr: &Expr, columns: &[String]) -> Result<String, Error> {
        let sql = self.own(expr, columns)?;
        Ok(if D::BIT.is_none() || is_condition(expr) { sql } else { format!("({sql} = 1)") })
    }

    /// As `expr`, a condition if it `is_condition`.
    fn own(&mut self, expr: &Expr, columns: &[String]) -> Result<String, Error> {
        let missing = || Error::invalid("a column that is not there");
        let all = |this: &mut Self, of: &[Expr], by: &str| -> Result<String, Error> {
            Ok(format!("({})", this.exprs(of, columns)?.join(by)))
        };
        let conditions = |this: &mut Self, of: &[Expr], by: &str| -> Result<String, Error> {
            let of = of.iter().map(|of| this.condition(of, columns)).collect::<Result<Vec<_>, _>>()?;
            Ok(format!("({})", of.join(by)))
        };
        Ok(match &expr.is {
            Is::Column(at) => columns.get(*at).cloned().ok_or_else(missing)?,
            Is::Outer { steps, at } => {
                let of = self.outer.len().checked_sub(*steps).and_then(|of| self.outer.get(of)?.get(*at));
                of.cloned().ok_or_else(missing)?
            }
            Is::Null => D::null(&expr.of),
            Is::Constant(value) => D::constant(value, &expr.of)?,
            Is::Cast(value) => D::cast(&self.expr(value, columns)?, &value.of, &expr.of)?,
            Is::CastAtSource(value) => D::cast_at_source(&self.expr(value, columns)?, &expr.of)?,
            Is::AsAtSource { value, named } => D::as_at_source(&self.expr(value, columns)?, named),
            Is::Compare(how, two) => {
                let [left, right] = &**two;
                let of = [&left.of, &right.of];
                compared::<D>(*how, &self.expr(left, columns)?, &self.expr(right, columns)?, of)?
            }
            Is::And(of) => conditions(self, of, " AND ")?,
            Is::Or(of) => conditions(self, of, " OR ")?,
            Is::Not(of) => match &of.is {
                Is::IsNull(of) => format!("({} IS NOT NULL)", self.expr(of, columns)?),
                _ => format!("(NOT {})", self.condition(of, columns)?),
            },
            Is::IsNull(of) => format!("({} IS NULL)", self.expr(of, columns)?),
            Is::Like { value, pattern, plain } => {
                let like = D::like(&self.expr(value, columns)?, &self.expr(pattern, columns)?, *plain);
                like.map_or_else(|| unsupported::<D, _>("this LIKE"), Ok)?
            }
            Is::In { among, .. } if among.is_empty() => truth::<D>(false).to_owned(),
            Is::In { value, among } if D::pads(&value.of) => {
                let sql = self.expr(value, columns)?;
                let mut any = String::new();
                for one in among {
                    let equal = compared::<D>(Compare::Equal, &sql, &self.expr(one, columns)?, [&value.of, &one.of])?;
                    any = repeated::<D>(if any.is_empty() { equal } else { format!("{any} OR {equal}") })?;
                }
                format!("({any})")
            }
            Is::In { value, among } => {
                format!("({} IN {})", self.expr(value, columns)?, all(self, among, ", ")?)
            }
            Is::Coalesce(of) => format!("coalesce{}", all(self, of, ", ")?),
            Is::Case { whens, otherwise } => {
                let mut sql = "(CASE".to_owned();
                for (when, then) in whens {
                    sql += &format!(" WHEN {} THEN {}", self.condition(when, columns)?, self.expr(then, columns)?);
                }
                if let Some(otherwise) = otherwise {
                    sql += &format!(" ELSE {}", self.expr(otherwise, columns)?);
                }
                sql + " END)"
            }
            Is::Call { name, args } => {
                let types: Vec<Type> = args.iter().map(|arg| arg.of.clone()).collect();
                let args = self.exprs(args, columns)?;
                match D::call(name, &types, &args) {
                    Some(called) if functions::listed(name, &types).is_some() => called,
                    // As its plan says it is: the database's own may answer another type.
                    Some(called) => D::cast(&called, &Type::Null, &expr.of)?,
                    None => return unlisted::<D, _>(name, &types),
                }
            }
            Is::Aggregate(call) => self.aggregate(call, &expr.of, columns)?,
            Is::Window(call) => self.window(call, &expr.of, columns)?,
            Is::Scalar(of) => format!("({})", self.within(of, columns)?),
            Is::Exists(of) => format!("(EXISTS ({}))", self.within(of, columns)?),
            Is::Within { value, .. } if !D::IN_SUBQUERY || D::pads(&value.of) => {
                return unsupported::<D, _>("an IN of a subquery");
            }
            Is::Within { value, among } => {
                let value = self.expr(value, columns)?;
                format!("({value} IN ({}))", self.within(among, columns)?)
            }
        })
    }

    /// A call over rows, and whether its answer is to be cast.
    fn over_rows(
        &mut self,
        (name, args): (&str, &[Expr]),
        distinct: bool,
        filter: Option<&Expr>,
        sorts: &[Key],
        columns: &[String],
    ) -> Result<(String, bool), Error> {
        if let Some(arg) = args.iter().find(|arg| distinct && D::pads(&arg.of)) {
            return unsupported::<D, _>(format!("an aggregate of DISTINCT {}", arg.of));
        }
        if !D::SORTED_AGGREGATES && !sorts.is_empty() {
            return unsupported::<D, _>("an ORDER BY within an aggregate");
        }
        let types: Vec<Type> = args.iter().map(|arg| arg.of.clone()).collect();
        let args = self.exprs(args, columns)?;
        let Some(mut called) = D::over_rows(name, &types, &args) else {
            return unlisted::<D, _>(name, &types);
        };
        let is_of_rows = name == "count" && args.is_empty();
        if let Some(filter) = filter {
            let filter = self.condition(filter, columns)?;
            if is_of_rows {
                called.args = vec!["1".to_owned()];
            }
            for arg in &mut called.args {
                *arg = format!("CASE WHEN {filter} THEN {arg} END");
            }
        }
        let args = if is_of_rows && filter.is_none() { "*".to_owned() } else { called.args.join(", ") };
        let distinct = if distinct { "DISTINCT " } else { "" };
        let sorts = self.keys(sorts, columns)?;
        let order = if sorts.is_empty() { String::new() } else { format!(" ORDER BY {}", sorts.join(", ")) };
        Ok((format!("{}({distinct}{args}{order})", D::named(name)), called.is_cast))
    }

    fn aggregate(&mut self, call: &Aggregate, of: &Type, columns: &[String]) -> Result<String, Error> {
        let within = call.filter.as_ref().filter(|_| !D::FILTERS);
        let of_rows = (&*call.name, &call.args[..]);
        let (mut sql, is_cast) = self.over_rows(of_rows, call.distinct, within, &call.sorts, columns)?;
        if let Some(filter) = call.filter.as_ref().filter(|_| D::FILTERS) {
            sql += &format!(" FILTER (WHERE {})", self.expr(filter, columns)?);
        }
        if is_cast { D::cast(&sql, &Type::Null, of) } else { Ok(sql) }
    }

    fn window(&mut self, call: &Window, of: &Type, columns: &[String]) -> Result<String, Error> {
        if call.distinct {
            return unsupported::<D, _>("a DISTINCT over a window");
        }
        let (called, is_cast) = self.over_rows((&call.name, &call.args), false, None, &[], columns)?;
        let mut over = Vec::new();
        let partitions = self.exprs(&call.partitions, columns)?;
        let partitions = partitions.iter().zip(&call.partitions).flat_map(|(sql, of)| D::group_keys(sql, &of.of));
        let partitions: Vec<String> = partitions.collect();
        if !partitions.is_empty() {
            over.push(format!("PARTITION BY {}", partitions.join(", ")));
        }
        let sorts = self.keys(&call.sorts, columns)?;
        if !sorts.is_empty() {
            over.push(format!("ORDER BY {}", sorts.join(", ")));
        } else if !D::BARE_WINDOWS {
            over.push("ORDER BY (SELECT NULL)".to_owned());
        }
        let bound = |of: Bound| match of {
            Bound::First => "UNBOUNDED PRECEDING".to_owned(),
            Bound::Preceding(rows) => format!("{rows} PRECEDING"),
            Bound::Current => "CURRENT ROW".to_owned(),
            Bound::Following(rows) => format!("{rows} FOLLOWING"),
            Bound::Last => "UNBOUNDED FOLLOWING".to_owned(),
        };
        let by = if call.by_rows { "ROWS" } else { "RANGE" };
        if D::BARE_WINDOWS || !FRAMELESS.contains(&&*call.name) {
            let counts = |of| matches!(of, Bound::Preceding(_) | Bound::Following(_));
            if !D::BARE_WINDOWS && !call.by_rows && (counts(call.lower) || counts(call.upper)) {
                return unsupported::<D, _>("a RANGE of an offset");
            }
            over.push(format!("{by} BETWEEN {} AND {}", bound(call.lower), bound(call.upper)));
        }
        let sql = format!("{called} OVER ({})", over.join(" "));
        if is_cast { D::cast(&sql, &Type::Null, of) } else { Ok(sql) }
    }
}

/// Those that answer the same whatever their frame.
const FRAMELESS: [&str; 8] = ["row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "ntile", "lead", "lag"];

fn unlisted<D: Dialect, T>(name: &str, types: &[Type]) -> Result<T, Error> {
    let types: Vec<String> = types.iter().map(Type::to_string).collect();
    unsupported::<D, _>(format!("the function {name}({})", types.join(", ")))
}
