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

/// Of no items, a `NULL` that nothing reads: not every database takes a `SELECT` of none.
fn select<D: Dialect>(items: &[String]) -> String {
    if items.is_empty() {
        return "SELECT NULL".to_owned();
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

/// The parts of `on` that must all hold.
fn conjuncts(on: &Expr) -> Vec<&Expr> {
    match &on.is {
        Is::And(all) => all.iter().flat_map(conjuncts).collect(),
        _ => vec![on],
    }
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
        let sql = self.relation(relation)?;
        let name = self.name();
        Ok(From { sql: format!("({sql}) AS {name}"), columns: columns_of::<D>(&name, relation.columns.len()) })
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
                let sql = self.sorted(input, keys)?;
                if self.in_union { sql + D::in_order() } else { sql }
            }
            Node::Fetch { input, count, skip } => {
                // A database may drop the order of a query within another.
                let sql = match &input.node {
                    Node::Sort { input, keys } => self.sorted(input, keys)?,
                    _ => {
                        let from = self.from(input)?;
                        format!("{} FROM {}", select::<D>(&from.columns), from.sql)
                    }
                };
                sql + &D::limit(*count, *skip)
            }
            Node::Aggregate { input, keys, measures } => {
                let from = self.from(input)?;
                let mut items = self.exprs(keys, &from.columns)?;
                items.extend(self.exprs(measures, &from.columns)?);
                if items.is_empty() {
                    return Ok(format!("SELECT count(*) FROM {}", from.sql));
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
                let definition = self.relation(definition)?;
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
        let condition = self.expr(condition, &from.columns)?;
        Ok(format!("{} FROM {} WHERE {condition}{fence}", select::<D>(&from.columns), from.sql))
    }

    fn sorted(&mut self, input: &Relation, keys: &[Key]) -> Result<String, Error> {
        let from = self.from(input)?;
        let keys = self.keys(keys, &from.columns)?;
        let order = if keys.is_empty() { String::new() } else { format!(" ORDER BY {}", keys.join(", ")) };
        Ok(format!("{} FROM {}{order}", select::<D>(&from.columns), from.sql))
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
            return Ok(format!("{} FROM {one} WHERE FALSE", select::<D>(&nulls())));
        }
        if columns.is_empty() {
            let name = self.name();
            let ones = vec![vec!["1".to_owned()]; rows.len()];
            return Ok(format!("SELECT NULL FROM {}", D::values(&ones, &[D::quoted("n")], &name)));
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
                let on = on.map_or_else(|| Ok("TRUE".to_owned()), |on| self.expr(on, &both))?;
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
            _ => format!("{} FROM {kept}", select::<D>(&[&columns[..], &[format!("({meets})")]].concat())),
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
        let never_null = |part: &&Expr| matches!(part.is, Is::Compare(Compare::NotDistinct | Compare::Distinct, _));
        if !matches!(kind, Join::Mark(_)) || parts.iter().all(never_null) {
            return Ok(format!("EXISTS (SELECT 1 FROM {other} WHERE {})", self.expr(on, both)?));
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
                (Some(true), Some(false)) => Some((&two[0], &two[1])),
                (Some(false), Some(true)) => Some((&two[1], &two[0])),
                _ => None,
            };
            if let Some((value, found)) = ordered {
                let (value, found) = (self.expr(value, both)?, self.expr(found, both)?);
                let rest = parts.iter().filter(|part| never_null(part));
                let rest = rest.map(|part| self.expr(part, both)).collect::<Result<Vec<_>, _>>()?;
                let rest = if rest.is_empty() { String::new() } else { format!(" WHERE {}", rest.join(" AND ")) };
                return Ok(format!("{value} IN (SELECT {found} FROM {other}{rest})"));
            }
        }
        Ok(format!("TRUE = ANY (SELECT {} FROM {other})", self.expr(on, both)?))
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
        let key = |key: &Key| Ok(D::sort_key(&self.expr(&key.expr, columns)?, key.descending, key.nulls_first));
        keys.iter().map(key).collect()
    }

    fn exprs(&mut self, exprs: &[Expr], columns: &[String]) -> Result<Vec<String>, Error> {
        exprs.iter().map(|expr| self.expr(expr, columns)).collect()
    }

    fn within(&mut self, relation: &Relation, columns: &[String]) -> Result<String, Error> {
        self.outer.push(columns.to_vec());
        let sql = self.relation(relation);
        self.outer.pop();
        sql
    }

    /// `expr`, over the row whose columns are called `columns`. It is one operand of whatever it is put in.
    pub fn expr(&mut self, expr: &Expr, columns: &[String]) -> Result<String, Error> {
        let missing = || Error::invalid("a column that is not there");
        let all = |this: &mut Self, of: &[Expr], by: &str| -> Result<String, Error> {
            Ok(format!("({})", this.exprs(of, columns)?.join(by)))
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
            Is::Compare(how, two) => D::compare(*how, &self.expr(&two[0], columns)?, &self.expr(&two[1], columns)?),
            Is::And(of) => all(self, of, " AND ")?,
            Is::Or(of) => all(self, of, " OR ")?,
            Is::Not(of) => match &of.is {
                Is::IsNull(of) => format!("({} IS NOT NULL)", self.expr(of, columns)?),
                _ => format!("(NOT {})", self.expr(of, columns)?),
            },
            Is::IsNull(of) => format!("({} IS NULL)", self.expr(of, columns)?),
            Is::Like { value, pattern, plain } => {
                let like = D::like(&self.expr(value, columns)?, &self.expr(pattern, columns)?, *plain);
                like.map_or_else(|| unsupported::<D, _>("this LIKE"), Ok)?
            }
            Is::In { among, .. } if among.is_empty() => "FALSE".to_owned(),
            Is::In { value, among } => {
                format!("({} IN {})", self.expr(value, columns)?, all(self, among, ", ")?)
            }
            Is::Coalesce(of) => format!("coalesce{}", all(self, of, ", ")?),
            Is::Case { whens, otherwise } => {
                let mut sql = "(CASE".to_owned();
                for (when, then) in whens {
                    sql += &format!(" WHEN {} THEN {}", self.expr(when, columns)?, self.expr(then, columns)?);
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
            Is::Within { .. } if !D::IN_SUBQUERY => return unsupported::<D, _>("an IN of a subquery"),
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
        sorts: &[Key],
        columns: &[String],
    ) -> Result<(String, bool), Error> {
        let types: Vec<Type> = args.iter().map(|arg| arg.of.clone()).collect();
        let args = self.exprs(args, columns)?;
        let Some(called) = D::over_rows(name, &types, &args) else {
            return unlisted::<D, _>(name, &types);
        };
        let args = if name == "count" && args.is_empty() { "*".to_owned() } else { called.args.join(", ") };
        let distinct = if distinct { "DISTINCT " } else { "" };
        let sorts = self.keys(sorts, columns)?;
        let order = if sorts.is_empty() { String::new() } else { format!(" ORDER BY {}", sorts.join(", ")) };
        Ok((format!("{name}({distinct}{args}{order})"), called.is_cast))
    }

    fn aggregate(&mut self, call: &Aggregate, of: &Type, columns: &[String]) -> Result<String, Error> {
        let (mut sql, is_cast) = self.over_rows((&call.name, &call.args), call.distinct, &call.sorts, columns)?;
        if let Some(filter) = &call.filter {
            sql += &format!(" FILTER (WHERE {})", self.expr(filter, columns)?);
        }
        if is_cast { D::cast(&sql, &Type::Null, of) } else { Ok(sql) }
    }

    fn window(&mut self, call: &Window, of: &Type, columns: &[String]) -> Result<String, Error> {
        if call.distinct {
            return unsupported::<D, _>("a DISTINCT over a window");
        }
        let (called, is_cast) = self.over_rows((&call.name, &call.args), false, &[], columns)?;
        let mut over = Vec::new();
        let partitions = self.exprs(&call.partitions, columns)?;
        if !partitions.is_empty() {
            over.push(format!("PARTITION BY {}", partitions.join(", ")));
        }
        let sorts = self.keys(&call.sorts, columns)?;
        if !sorts.is_empty() {
            over.push(format!("ORDER BY {}", sorts.join(", ")));
        }
        let bound = |of: Bound| match of {
            Bound::First => "UNBOUNDED PRECEDING".to_owned(),
            Bound::Preceding(rows) => format!("{rows} PRECEDING"),
            Bound::Current => "CURRENT ROW".to_owned(),
            Bound::Following(rows) => format!("{rows} FOLLOWING"),
            Bound::Last => "UNBOUNDED FOLLOWING".to_owned(),
        };
        let by = if call.by_rows { "ROWS" } else { "RANGE" };
        over.push(format!("{by} BETWEEN {} AND {}", bound(call.lower), bound(call.upper)));
        let sql = format!("{called} OVER ({})", over.join(" "));
        if is_cast { D::cast(&sql, &Type::Null, of) } else { Ok(sql) }
    }
}

fn unlisted<D: Dialect, T>(name: &str, types: &[Type]) -> Result<T, Error> {
    let types: Vec<String> = types.iter().map(Type::to_string).collect();
    unsupported::<D, _>(format!("the function {name}({})", types.join(", ")))
}
