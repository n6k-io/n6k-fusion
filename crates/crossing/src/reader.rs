//! Reads the client's relations and expressions as DataFusion's. A relation that is not served is refused, and so is a
//! table the client may not name: what is not listed here cannot be reached.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use datafusion::arrow::datatypes::DataType;
use datafusion::catalog::TableProvider;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, NullEquality, ScalarValue, TableReference};
use datafusion::datasource::provider_as_source;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{FunctionRegistry, SessionState};
use datafusion::functions_window::expr_fn::row_number;
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion::logical_expr::expr::{WindowFunction, WindowFunctionParams};
use datafusion::logical_expr::requalify_sides_if_needed;
use datafusion::logical_expr::{
    Expr, Join, JoinType, LogicalPlan, LogicalPlanBuilder, Projection, WindowFrame, WindowFrameBound, WindowFrameUnits,
    WindowFunctionDefinition, col, lit,
};
use datafusion_substrait::extensions::Extensions;
use datafusion_substrait::logical_plan::consumer::{
    DefaultSubstraitConsumer, SubstraitConsumer, field_from_substrait_type, from_join_rel, from_read_rel,
    from_scalar_function, from_substrait_rel, from_substrait_rex, from_substrait_rex_vec, from_substrait_sorts,
};
use datafusion_substrait::substrait::proto::expression::ScalarFunction;
use datafusion_substrait::substrait::proto::expression::literal::LiteralType;
use datafusion_substrait::substrait::proto::expression::mask_expression::StructItem;
use datafusion_substrait::substrait::proto::expression::{Literal, RexType};
use datafusion_substrait::substrait::proto::read_rel::ReadType;
use datafusion_substrait::substrait::proto::rel::RelType;
use datafusion_substrait::substrait::proto::r#type::{I64, Kind, Nullability, UserDefined};
use datafusion_substrait::substrait::proto::{
    Expression, ExtensionLeafRel, ExtensionMultiRel, ExtensionSingleRel, ReadRel, Rel, RelRoot, Type,
};
use datafusion_substrait::substrait::proto::{JoinRel, join_rel};

use crate::error::LinkError;
use crate::extension;
use crate::like;
use crate::plan::{ClientPlan, CompatDetail, CteDetail, Detail, DistinctDetail};
use crate::security::{check_calls, check_functions, check_logical};
use crate::session::{Name, SEAMS, Seam, Session};
use crate::types::{honours, readable, to_client};
use n6k_fusion_core::align::{aligned, aligned_expr};
use n6k_fusion_core::error::{ErrorKind, ProviderError};
use n6k_fusion_core::fence::Fence;
use n6k_fusion_core::single::AtMostOne;
use n6k_fusion_core::types::{self, Column, Columns, TypeError};
use n6k_fusion_core::unsupported;
use n6k_fusion_core::view;
use n6k_fusion_core::write::ROW_ID;
use n6k_fusion_executor_datafusion::functions;

/// How deep relations may be once a plan's CTEs stand where they are read: more could overflow the stack, which kills the
/// process.
const DEEPEST: usize = crate::plan::MAX_LEVELS;
/// How many relations and expressions the CTEs may then stand for: one that reads another twice, and so on, doubles with
/// each.
const MOST_OF_CTES: usize = 100_000;

use crate::connection::COMPAT_SINGLE_ROWS as SINGLE_ROWS;

/// Numbers the left rows of a single join.
const SINGLE_ROW: &str = "__n6k_single_row";

fn invalid(message: impl Into<String>) -> DataFusionError {
    ProviderError::of(ErrorKind::Other, message)
}

fn refused(what: impl std::fmt::Display) -> DataFusionError {
    ProviderError::of(ErrorKind::Permission, format!("n6k-fusion refuses {what}"))
}

#[derive(Clone, Copy, Default)]
struct Size {
    /// Of relations, where it reads now and at its most.
    depth: usize,
    deepest: usize,
    parts: usize,
}

struct Cte {
    number: u64,
    plan: LogicalPlan,
    size: Size,
}

#[derive(Default)]
struct Progress {
    size: Size,
    /// Those that may be read where it reads now.
    ctes: Vec<Cte>,
    of_ctes: usize,
    named: Vec<Name>,
    seams: Vec<Arc<Seam>>,
}

pub struct Reader<'a> {
    plan: &'a ClientPlan,
    /// DataFusion's own, for what it keeps of the scopes it is in.
    inner: DefaultSubstraitConsumer<'a>,
    /// `None` reaches no table.
    session: Option<&'a Session>,
    progress: Mutex<Progress>,
}

impl<'a> Reader<'a> {
    fn compat_of(&self, join: &JoinRel) -> Result<Option<&'a CompatDetail>> {
        let Some(enhancement) = join.advanced_extension.as_ref().and_then(|a| a.enhancement.as_ref()) else {
            return Ok(None);
        };
        match self.detail(Some(&enhancement.value))? {
            Detail::Compat(compat) => Ok(Some(compat)),
            _ => Err(invalid("a join's enhancement is crossing.Compat or nothing")),
        }
    }

    /// `compat_single_rows`: whether any one of the right rows a left row meets will do, as with DuckDB's
    /// `scalar_subquery_error_on_multiple_rows = false`, in place of an error.
    fn any_single_row(&self, join: &JoinRel) -> Result<bool> {
        let mut any = false;
        for option in self.compat_of(join)?.into_iter().flat_map(|compat| &compat.options) {
            if option.name != SINGLE_ROWS {
                return Err(invalid(format!("a single join takes no option {:?}", option.name)));
            }
            any = match &option.preference[..] {
                [value] if value == "error" => false,
                [value] if value == "any" => true,
                values => {
                    let said = format!("n6k-fusion does not do {SINGLE_ROWS} {}", values.join(", "));
                    return Err(ProviderError::of(ErrorKind::NotImplemented, said));
                }
            };
        }
        Ok(any)
    }

    /// DuckDB's single join, as a left join whose left rows are numbered, and may each be met once at most.
    async fn single(&self, join: &JoinRel) -> Result<LogicalPlan> {
        let any = self.any_single_row(join)?;
        let (Some(left), Some(right)) = (&join.left, &join.right) else {
            return Err(invalid("a join without both its inputs"));
        };
        let left = LogicalPlanBuilder::from(self.consume_rel(left).await?);
        let right = LogicalPlanBuilder::from(self.consume_rel(right).await?);
        let (left, right, _) = requalify_sides_if_needed(left, right)?;
        let condition = match &join.expression {
            Some(on) => self.consume_expression(on, &left.schema().join(right.schema())?).await?,
            None => lit(true),
        };
        let numbered = left.window(vec![row_number().alias(SINGLE_ROW)])?;
        let joined = numbered.join_on(right.build()?, JoinType::Left, vec![condition])?.build()?;
        let kept: Vec<Expr> =
            joined.schema().columns().into_iter().filter(|c| c.name != SINGLE_ROW).map(Expr::Column).collect();
        let checked = AtMostOne::over(joined, datafusion::common::Column::from_name(SINGLE_ROW), any);
        LogicalPlanBuilder::from(checked).project(kept)?.build()
    }

    pub fn new(plan: &'a ClientPlan, state: &'a SessionState, session: Option<&'a Session>) -> Self {
        let inner = DefaultSubstraitConsumer::new(&plan.extensions, state);
        Self { plan, inner, session, progress: Mutex::default() }
    }

    fn progress(&self) -> MutexGuard<'_, Progress> {
        self.progress.lock().expect("progress lock poisoned")
    }

    /// The tables it has read, in the order the plan names them.
    pub fn named(&self) -> Vec<Name> {
        self.progress().named.clone()
    }

    /// A relation, whole, and what it waits for the client to send.
    pub async fn relation(&self, root: &RelRoot) -> Result<(LogicalPlan, Vec<Arc<Seam>>), LinkError> {
        let input = root.input.as_ref().ok_or_else(|| invalid("a plan without a relation"))?;
        let logical = renamed(self.consume_rel(input).await?, &root.names)?;
        let (named, seams) = {
            let mut progress = self.progress();
            (progress.named.clone(), std::mem::take(&mut progress.seams))
        };
        check_logical(&logical, &named, &seams)?;
        check_functions(&logical)?;
        let logical = functions::as_listed(logical)?;
        unsupported::refuse_any(logical.schema())?;
        let logical = like::plan_backslashed(logical)?;
        Ok((view::expanded(null_aware_in(aligned(logical)?)?)?, seams))
    }

    /// An expression over the columns of `schema`.
    pub async fn expression(&self, expression: &Expression, schema: &DFSchema) -> Result<Expr, LinkError> {
        let expr = self.consume_expression(expression, schema).await?;
        unsupported::check_expr(&expr, schema)?;
        check_calls(&expr, schema)?;
        let expr = like::expr_backslashed(expr)?.data;
        Ok(aligned_expr(expr.unalias(), schema)?.data)
    }

    fn detail(&self, place: Option<&[u8]>) -> Result<&'a Detail> {
        place.and_then(|place| self.plan.detail(place)).ok_or_else(|| invalid("an extension relation says nothing"))
    }

    fn seam(&self, seam: &extension::Seam<Type>) -> Result<LogicalPlan> {
        let columns = seam.types.iter().enumerate().map(|(i, given)| {
            let held = field_from_substrait_type(self, given, &[], &mut 0)?;
            let data_type = types::Type::try_from(held.as_ref())
                .map_err(|e| ProviderError::of(ErrorKind::NotImplemented, e.to_string()))?;
            Ok(Column::new(format!("c{i}"), data_type, true))
        });
        let rows = Arc::new(Seam::new(seam.id, Columns::new(columns.collect::<Result<_>>()?)));
        self.progress().seams.push(Arc::clone(&rows));
        let name = TableReference::full(SEAMS.0, SEAMS.1, seam.id.to_string());
        LogicalPlanBuilder::scan(name, provider_as_source(rows), None)?.build()
    }

    async fn with_cte(&self, cte: &CteDetail, inputs: &[Rel]) -> Result<LogicalPlan> {
        let [definition, body] = inputs else {
            return Err(invalid("a CTE has a definition and a body"));
        };
        let before = std::mem::take(&mut self.progress().size);
        let plan = self.consume_rel(definition).await;
        let size = std::mem::replace(&mut self.progress().size, before);
        self.progress().ctes.push(Cte { number: cte.cte, plan: plan?, size });
        let read = self.consume_rel(body).await;
        self.progress().ctes.pop();
        read
    }

    fn cte(&self, reference: &CteDetail) -> Result<LogicalPlan> {
        let mut progress = self.progress();
        let cte = progress.ctes.iter().rev().find(|cte| cte.number == reference.cte);
        let Cte { plan, size, .. } = cte.ok_or_else(|| invalid("a CTE is read outside its body"))?;
        let (plan, size) = (plan.clone(), *size);
        progress.of_ctes = progress.of_ctes.saturating_add(size.parts);
        progress.size.parts = progress.size.parts.saturating_add(size.parts);
        progress.size.deepest = progress.size.deepest.max(progress.size.depth + size.deepest);
        if progress.of_ctes > MOST_OF_CTES {
            return Err(invalid("the plan is too large"));
        }
        if progress.size.deepest > DEEPEST {
            return Err(invalid("the plan is too deep"));
        }
        Ok(plan)
    }

    async fn first_of_each(&self, distinct: &DistinctDetail, input: &Rel) -> Result<LogicalPlan> {
        let input = self.consume_rel(input).await?;
        let schema = Arc::clone(input.schema());
        let partition_by = from_substrait_rex_vec(self, &distinct.targets, &schema).await?;
        let mut order_by = from_substrait_sorts(self, &distinct.sorts, &schema).await?;
        let window_frame = WindowFrame::new_bounds(
            WindowFrameUnits::Range,
            WindowFrameBound::Preceding(ScalarValue::Null),
            WindowFrameBound::CurrentRow,
        );
        window_frame.regularize_order_bys(&mut order_by)?;
        let number = Expr::from(WindowFunction {
            fun: WindowFunctionDefinition::WindowUDF(row_number_udwf()),
            params: WindowFunctionParams {
                args: Vec::new(),
                partition_by,
                order_by,
                window_frame,
                filter: None,
                null_treatment: None,
                distinct: false,
            },
        });
        let is_first = col(datafusion::common::Column::from_name(number.schema_name().to_string())).eq(lit(1_u64));
        let columns = schema.columns().into_iter().map(Expr::Column);
        LogicalPlanBuilder::from(input).window([number])?.filter(is_first)?.project(columns)?.build()
    }

    /// `read` with the table's own type for each column the client has another name for; `None` if there are none.
    /// The rows of `read` that meet `condition`, below a fence: nothing of the client's runs on one it drops.
    async fn granted(&self, condition: &Expression, read: &Rel) -> Result<LogicalPlan> {
        if !matches!(read.rel_type, Some(RelType::Read(_))) {
            return Err(invalid("a Granted over what is not a read"));
        }
        let read = self.consume_rel(read).await?;
        let condition = self.consume_expression(condition, read.schema()).await?;
        Ok(Fence::over(LogicalPlanBuilder::from(read).filter(condition)?.build()?))
    }

    fn with_own_types(&self, read: &ReadRel) -> Result<Option<ReadRel>> {
        let (Some(ReadType::NamedTable(table)), Some(session)) = (&read.read_type, self.session) else {
            return Ok(None);
        };
        let found = match &table.names[..] {
            [schema, table] => session.find(None, schema, table),
            [catalog, schema, table] => session.find(Some(catalog), schema, table),
            _ => None,
        };
        let Some((_, table)) = found else {
            return Ok(None);
        };
        let mut with = read.clone();
        let Some(schema) = &mut with.base_schema else {
            return Ok(None);
        };
        let mut changed = false;
        for (name, given) in schema.names.iter().zip(schema.r#struct.iter_mut().flat_map(|of| &mut of.types)) {
            let Some(own) = table.columns.get(name).map(|column| &column.data_type) else { continue };
            let Some(called) = to_client(own) else { continue };
            let held = field_from_substrait_type(self, given, &[], &mut 0)?;
            if types::Type::try_from(held.as_ref()).is_ok_and(|given| given == called) {
                *given = serde_json::from_value(readable(own)).map_err(|e| invalid(e.to_string()))?;
                changed = true;
            }
        }
        Ok(changed.then_some(with))
    }

    /// `read` with the table's `ROW_ID`, which its schema leaves out; `None` unless it projects the place after the last
    /// column, which is of that.
    fn with_row_id(read: &ReadRel) -> Option<ReadRel> {
        let schema = read.base_schema.as_ref()?;
        let past = |item: &StructItem| usize::try_from(item.field) == Ok(schema.names.len());
        if !read.projection.as_ref()?.select.as_ref()?.struct_items.iter().any(past) {
            return None;
        }
        let mut read = read.clone();
        let schema = read.base_schema.as_mut()?;
        schema.names.push(ROW_ID.to_owned());
        let row_id = I64 { nullability: Nullability::Nullable.into(), ..I64::default() };
        schema.r#struct.as_mut()?.types.push(Type { kind: Some(Kind::I64(row_id)) });
        Some(read)
    }
}

/// Those `consume_rel` and the extension handlers read, by `SUPPORTS`' names.
pub const RELATIONS: &[&str] = &[
    "read",
    "filter",
    "fetch",
    "aggregate",
    "sort",
    "join",
    "project",
    "set",
    "cross",
    "crossing.Slice",
    "crossing.Seam",
    "crossing.MaterializedCte",
    "crossing.CteRef",
    "crossing.DistinctOn",
    "crossing.Compat",
    "crossing.Granted",
];

#[async_trait]
impl SubstraitConsumer for Reader<'_> {
    async fn resolve_table_ref(&self, name: &TableReference) -> Result<Option<Arc<dyn TableProvider>>> {
        let broken = self.session.and_then(|session| session.why_broken(name.catalog(), name.schema()?, name.table()));
        if let Some(why) = broken {
            return Err(invalid(why));
        }
        let found = self.session.and_then(|session| session.find(name.catalog(), name.schema()?, name.table()));
        let Some((part, table)) = found else {
            let gone = self.session.and_then(|session| session.why_gone(name.catalog()?));
            if let Some(why) = gone {
                return Err(invalid(why));
            }
            let names: Vec<&str> = name.catalog().into_iter().chain(name.schema()).chain([name.table()]).collect();
            return Err(refused(format!("the table {names:?}")));
        };
        self.progress().named.push((part.name.clone(), table.schema.clone(), table.name.clone()));
        Session::provider(part, &table)
    }

    fn get_extensions(&self) -> &Extensions {
        self.inner.get_extensions()
    }

    fn get_function_registry(&self) -> &impl FunctionRegistry {
        self.inner.get_function_registry()
    }

    async fn consume_rel(&self, relation: &Rel) -> Result<LogicalPlan> {
        let kind = match &relation.rel_type {
            Some(
                RelType::Read(_)
                | RelType::Filter(_)
                | RelType::Fetch(_)
                | RelType::Aggregate(_)
                | RelType::Sort(_)
                | RelType::Join(_)
                | RelType::Project(_)
                | RelType::Set(_)
                | RelType::Cross(_)
                | RelType::ExtensionSingle(_)
                | RelType::ExtensionMulti(_)
                | RelType::ExtensionLeaf(_),
            )
            | None => None,
            Some(RelType::Reference(_)) => Some("reference"),
            Some(RelType::Write(_)) => Some("write"),
            Some(RelType::Ddl(_)) => Some("ddl"),
            Some(RelType::Update(_)) => Some("update"),
            Some(RelType::HashJoin(_)) => Some("hashJoin"),
            Some(RelType::MergeJoin(_)) => Some("mergeJoin"),
            Some(RelType::NestedLoopJoin(_)) => Some("nestedLoopJoin"),
            Some(RelType::Window(_)) => Some("window"),
            Some(RelType::Exchange(_)) => Some("exchange"),
            Some(RelType::Expand(_)) => Some("expand"),
        };
        if let Some(kind) = kind {
            return Err(refused(format!("a {kind} relation")));
        }
        {
            let size = &mut self.progress().size;
            size.parts += 1;
            size.depth += 1;
            size.deepest = size.deepest.max(size.depth);
            if size.deepest > DEEPEST {
                return Err(invalid("the plan is too deep"));
            }
        }
        let read = from_substrait_rel(self, relation).await;
        self.progress().size.depth -= 1;
        read
    }

    /// DuckDB pairs every row of one side with every row of the other by a join with no condition, of any type; DataFusion
    /// takes one only as an inner join.
    async fn consume_join(&self, join: &JoinRel) -> Result<LogicalPlan> {
        if join.r#type() == join_rel::JoinType::LeftSingle {
            return self.single(join).await;
        }
        if let Some(compat) = self.compat_of(join)? {
            let names: Vec<&str> = compat.options.iter().map(|option| option.name.as_str()).collect();
            return Err(invalid(format!("only a single join takes {}", names.join(", "))));
        }
        if join.expression.is_some() || join.r#type() == join_rel::JoinType::Inner {
            return from_join_rel(self, join).await;
        }
        let always = Literal { literal_type: Some(LiteralType::Boolean(true)), ..Literal::default() };
        let always = Expression { rex_type: Some(RexType::Literal(always)) };
        from_join_rel(self, &JoinRel { expression: Some(Box::new(always)), ..join.clone() }).await
    }

    async fn consume_scalar_function(&self, call: &ScalarFunction, schema: &DFSchema) -> Result<Expr> {
        let name = self.get_extensions().functions.get(&call.function_reference).cloned().unwrap_or_default();
        let function = name.split(':').next().unwrap_or(&name);
        for option in call.options.iter().filter(|o| o.name.starts_with("compat_") && o.name != like::ESCAPE) {
            let (option, preference) = (&option.name, &option.preference);
            match honours(option, function, preference) {
                Some(true) => {}
                Some(false) => {
                    let preference = preference.join(", ");
                    return Err(DataFusionError::NotImplemented(format!(
                        "n6k-fusion does not do {option} {preference}"
                    )));
                }
                None => return Err(invalid(format!("{function} takes no option {option:?}"))),
            }
        }
        let escape = like::escape_of(&name, call)?;
        Ok(match from_scalar_function(self, call, schema).await? {
            Expr::Like(mut like) if escape.is_some() => {
                like.escape_char = escape;
                Expr::Like(like)
            }
            expr => expr,
        })
    }

    async fn consume_expression(&self, expression: &Expression, schema: &DFSchema) -> Result<Expr> {
        self.progress().size.parts += 1;
        constant(from_substrait_rex(self, expression, schema).await?)
    }

    async fn consume_read(&self, read: &ReadRel) -> Result<LogicalPlan> {
        match &read.read_type {
            Some(ReadType::NamedTable(table)) if matches!(table.names.len(), 2 | 3) => {}
            Some(ReadType::NamedTable(table)) => return Err(refused(format!("the table {:?}", table.names))),
            Some(ReadType::VirtualTable(table)) => {
                self.progress().size.parts += table.expressions.iter().map(|row| row.fields.len()).sum::<usize>();
            }
            Some(ReadType::LocalFiles(_)) => return Err(refused("a localFiles relation")),
            Some(ReadType::ExtensionTable(_)) => return Err(refused("an extensionTable relation")),
            Some(ReadType::IcebergTable(_)) => return Err(refused("an icebergTable relation")),
            None => return Err(invalid("a read names no table")),
        }
        let own = self.with_own_types(read)?;
        let read = own.as_ref().unwrap_or(read);
        match Self::with_row_id(read) {
            Some(read) => from_read_rel(self, &read).await,
            None => from_read_rel(self, read).await,
        }
    }

    async fn consume_extension_leaf(&self, leaf: &ExtensionLeafRel) -> Result<LogicalPlan> {
        match self.detail(leaf.detail.as_ref().map(|d| d.value.as_ref()))? {
            Detail::Seam(seam) => self.seam(seam),
            Detail::CteRef(reference) => self.cte(reference),
            _ => Err(invalid("an extension relation without its input")),
        }
    }

    async fn consume_extension_single(&self, single: &ExtensionSingleRel) -> Result<LogicalPlan> {
        let input = single.input.as_ref().ok_or_else(|| invalid("an extension relation without its input"))?;
        match self.detail(single.detail.as_ref().map(|d| d.value.as_ref()))? {
            Detail::Slice(_) => self.consume_rel(input).await,
            Detail::DistinctOn(distinct) => self.first_of_each(distinct, input).await,
            Detail::Granted(granted) => self.granted(&granted.condition, input).await,
            Detail::Write(_) => {
                Err(ProviderError::of(ErrorKind::NotImplemented, "n6k-fusion does not serve a Write within a relation"))
            }
            _ => Err(invalid("an extension relation with one input")),
        }
    }

    async fn consume_extension_multi(&self, multi: &ExtensionMultiRel) -> Result<LogicalPlan> {
        match self.detail(multi.detail.as_ref().map(|d| d.value.as_ref()))? {
            Detail::MaterializedCte(cte) => self.with_cte(cte, &multi.inputs).await,
            _ => Err(invalid("an extension relation with several inputs")),
        }
    }

    /// What a type's Arrow form alone does not tell, such as that 16 bytes are a uuid.
    fn consume_type_metadata(&self, of: &Type) -> Result<Option<HashMap<String, String>>> {
        let Some(Kind::UserDefined(named)) = &of.kind else {
            return Ok(None);
        };
        let Some(Ok(of)) = crate::types::of_named(named) else {
            return Ok(None);
        };
        let labelled = of.field("", true);
        Ok((!labelled.metadata().is_empty())
            .then(|| labelled.metadata().iter().map(|(k, v)| (k.clone(), v.clone())).collect()))
    }

    fn consume_user_defined_type(&self, named: &UserDefined) -> Result<DataType> {
        let of = crate::types::of_named(named).ok_or_else(|| invalid("a type of its own without a name"))?;
        Ok(of?.storage())
    }

    fn push_outer_schema(&self, schema: Arc<DFSchema>) {
        self.inner.push_outer_schema(schema);
    }

    fn pop_outer_schema(&self) {
        self.inner.pop_outer_schema();
    }

    fn get_outer_schema(&self, steps_out: usize) -> Option<Arc<DFSchema>> {
        self.inner.get_outer_schema(steps_out)
    }
}

/// The client says most constants as a cast of their text, which DataFusion reads otherwise than it writes them.
fn constant(expr: Expr) -> Result<Expr> {
    let Expr::Cast(cast) = &expr else {
        return Ok(expr);
    };
    let (Expr::Literal(ScalarValue::Utf8(Some(text)), _), Ok(of)) =
        (&*cast.expr, types::Type::try_from(cast.field.as_ref()))
    else {
        return Ok(expr);
    };
    let value = of.read_constant(text).map_err(|error| match error {
        TypeError::NoConstant(_) => ProviderError::of(ErrorKind::NotImplemented, error.to_string()),
        error => error.into(),
    })?;
    Ok(of.literal(ScalarValue::try_from_array(&value, 0)?))
}

/// `plan` with its columns called `names`. DataFusion would have names for a struct's fields too, which its type says.
fn renamed(plan: LogicalPlan, names: &[String]) -> Result<LogicalPlan> {
    let columns = plan.schema().fields();
    if names.is_empty() || columns.iter().map(|column| column.name()).eq(names) {
        return Ok(plan);
    }
    if columns.len() != names.len() {
        return Err(invalid(format!("a plan has {} names for {} columns", names.len(), columns.len())));
    }
    let (exprs, input) = match plan {
        LogicalPlan::Projection(projection) => (projection.expr, projection.input),
        other => (other.schema().columns().into_iter().map(Expr::Column).collect(), Arc::new(other)),
    };
    let exprs = exprs.into_iter().zip(names).map(|(expr, name)| match &expr {
        Expr::Column(column) if column.name == *name => Ok(expr),
        _ => expr.alias_if_changed(name.clone()),
    });
    Projection::try_new(exprs.collect::<Result<_>>()?, input).map(LogicalPlan::Projection)
}

/// The client sends `x IN (…)` as a mark join on `=`, whose mark is NULL where SQL's `IN` is, and
/// `EXISTS` as one on `IS NOT DISTINCT FROM`. DataFusion's reader tells them apart only by how
/// they compare nulls, and marks neither null-aware.
fn null_aware_in(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| match node {
        LogicalPlan::Join(join)
            if join.join_type == JoinType::LeftMark
                && join.null_equality == NullEquality::NullEqualsNothing
                && !join.on.is_empty() =>
        {
            let null_aware_value_keys = join.on.len();
            let aware = Join { null_aware: true, null_aware_value_keys, ..join };
            Ok(Transformed::yes(LogicalPlan::Join(aware).recompute_schema()?))
        }
        other => Ok(Transformed::no(other)),
    })?
    .map_data(|plan| plan.transform_up(|node| node.recompute_schema().map(Transformed::yes)).map(|t| t.data))
    .map(|t| t.data)
}
