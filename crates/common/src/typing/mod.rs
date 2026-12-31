//! What each column and expression of a plan is, for whoever runs one without DataFusion: a plan's relations with every
//! type worked out, and what is compared, joined or put in one column of one type.

mod align;
mod constant;
mod fails;
pub mod options;
mod read;

use arrow::array::ArrayRef;

use crate::types::{ColumnError, Type};

pub use read::Reader;

/// Of a subquery used as a value.
pub const MANY_ROWS: &str = "More than one row returned by a subquery used as an expression - scalar subqueries can \
                             only return a single row.";

#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    pub name: String,
    pub of: Type,
    /// Why it may not be read as it is, if so: it may still be tested for NULL, counted, passed on, or cast where it
    /// lies.
    pub unread: Option<ColumnError>,
}

impl Column {
    pub fn new(name: impl Into<String>, of: Type) -> Self {
        Self { name: name.into(), of, unread: None }
    }

    /// One of a table.
    pub fn served(column: &crate::types::Column) -> Self {
        let unread = column.unsupported.clone();
        let unread = unread.map(|error| ColumnError { column: column.name.clone(), error });
        Self { name: column.name.clone(), of: column.data_type.clone(), unread }
    }
}

#[derive(Clone, Debug)]
pub struct Relation {
    pub columns: Vec<Column>,
    pub node: Node,
}

#[derive(Clone, Debug)]
pub enum Node {
    /// By the names its columns have there.
    Table {
        schema: String,
        name: String,
        columns: Vec<String>,
    },
    /// Rows of as many values as it has columns.
    Values(Vec<Vec<Expr>>),
    Project {
        input: Box<Relation>,
        exprs: Vec<Expr>,
    },
    Filter {
        input: Box<Relation>,
        condition: Expr,
    },
    /// A `Filter` below which nothing over it may run.
    Granted {
        input: Box<Relation>,
        condition: Expr,
    },
    Fetch {
        input: Box<Relation>,
        count: Option<u64>,
        skip: u64,
    },
    Sort {
        input: Box<Relation>,
        keys: Vec<Key>,
    },
    /// Its keys, then its measures.
    Aggregate {
        input: Box<Relation>,
        keys: Vec<Expr>,
        measures: Vec<Expr>,
    },
    /// `on` is over the columns of the left, then the right's; `None` is every pair.
    Join {
        kind: Join,
        left: Box<Relation>,
        right: Box<Relation>,
        on: Option<Expr>,
    },
    Set {
        of: Set,
        all: bool,
        inputs: Vec<Relation>,
    },
    /// `definition` is what each `Cte` of `number` in `body` reads.
    With {
        number: u64,
        definition: Box<Relation>,
        body: Box<Relation>,
    },
    Cte(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Left,
    Right,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Join {
    Inner,
    Left,
    Right,
    Full,
    /// The rows of one side that meet one of the other's.
    Semi(Side),
    /// And those that meet none.
    Anti(Side),
    /// Every row of one side, and whether it meets one of the other's: NULL where only a NULL keeps it from being told.
    Mark(Side),
    /// `Left`, where a left row that meets several is an error, or with `any` has any one of them.
    Single {
        any: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Set {
    Union,
    Intersect,
    Except,
}

#[derive(Clone, Debug)]
pub struct Key {
    pub expr: Expr,
    pub descending: bool,
    pub nulls_first: bool,
}

#[derive(Clone, Debug)]
pub struct Expr {
    pub of: Type,
    pub is: Is,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compare {
    Equal,
    NotEqual,
    Less,
    LessOrEqual,
    Greater,
    GreaterOrEqual,
    Distinct,
    NotDistinct,
}

#[derive(Clone, Debug)]
pub enum Is {
    /// The input's, by its place.
    Column(usize),
    /// One of the row a subquery is worked out for, `steps` queries out.
    Outer {
        steps: usize,
        at: usize,
    },
    Null,
    /// In an array of one.
    Constant(ArrayRef),
    /// Of its value's type to `of`.
    Cast(Box<Expr>),
    /// A cast of a column that is not read as it is, which its source does.
    CastAtSource(Box<Expr>),
    /// Of a value its source casts to its own type `named`, to compare with a column of that type.
    AsAtSource {
        value: Box<Expr>,
        named: String,
    },
    Compare(Compare, Box<[Expr; 2]>),
    And(Vec<Expr>),
    Or(Vec<Expr>),
    Not(Box<Expr>),
    IsNull(Box<Expr>),
    /// `\` escapes in `pattern`, or with `plain`, nothing does.
    Like {
        value: Box<Expr>,
        pattern: Box<Expr>,
        plain: bool,
    },
    In {
        value: Box<Expr>,
        among: Vec<Expr>,
    },
    Coalesce(Vec<Expr>),
    Case {
        whens: Vec<(Expr, Expr)>,
        otherwise: Option<Box<Expr>>,
    },
    /// By its name in `functions`, or Substrait's where that has none.
    Call {
        name: String,
        args: Vec<Expr>,
    },
    Aggregate(Box<Aggregate>),
    Window(Box<Window>),
    Scalar(Box<Relation>),
    Exists(Box<Relation>),
    /// Whether a value is in the one column of a relation.
    Within {
        value: Box<Expr>,
        among: Box<Relation>,
    },
}

#[derive(Clone, Debug)]
pub struct Aggregate {
    pub name: String,
    pub args: Vec<Expr>,
    pub distinct: bool,
    pub filter: Option<Expr>,
    pub sorts: Vec<Key>,
}

#[derive(Clone, Debug)]
pub struct Window {
    /// One of `functions::WINDOWS`, or as an `Aggregate`'s.
    pub name: String,
    pub args: Vec<Expr>,
    pub distinct: bool,
    pub partitions: Vec<Expr>,
    pub sorts: Vec<Key>,
    /// Whether the bounds count rows, or tell rows by their sort key.
    pub by_rows: bool,
    pub lower: Bound,
    pub upper: Bound,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bound {
    First,
    Preceding(u64),
    Current,
    Following(u64),
    Last,
}

impl Expr {
    pub fn new(of: Type, is: Is) -> Self {
        Self { of, is }
    }

    /// Each expression right within this one, but for a subquery's.
    pub fn parts(&self) -> Vec<&Expr> {
        match &self.is {
            Is::Column(_) | Is::Outer { .. } | Is::Null | Is::Constant(_) | Is::Scalar(_) | Is::Exists(_) => Vec::new(),
            Is::Cast(of) | Is::CastAtSource(of) | Is::AsAtSource { value: of, .. } | Is::Not(of) | Is::IsNull(of) => {
                vec![of]
            }
            Is::Compare(_, two) => two.iter().collect(),
            Is::And(all) | Is::Or(all) | Is::Coalesce(all) | Is::Call { args: all, .. } => all.iter().collect(),
            Is::Like { value, pattern, .. } => vec![value, pattern],
            Is::In { value, among } => std::iter::once(&**value).chain(among).collect(),
            Is::Case { whens, otherwise } => {
                whens.iter().flat_map(|(when, then)| [when, then]).chain(otherwise.as_deref()).collect()
            }
            Is::Aggregate(call) => {
                call.args.iter().chain(&call.filter).chain(call.sorts.iter().map(|key| &key.expr)).collect()
            }
            Is::Window(call) => {
                call.args.iter().chain(&call.partitions).chain(call.sorts.iter().map(|key| &key.expr)).collect()
            }
            Is::Within { value, .. } => vec![value],
        }
    }

    fn subquery(&self) -> Option<&Relation> {
        match &self.is {
            Is::Scalar(of) | Is::Exists(of) | Is::Within { among: of, .. } => Some(of),
            _ => None,
        }
    }
}
