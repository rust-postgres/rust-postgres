use crate::Error;
use crate::client::InnerClient;
use crate::codec::FrontendMessage;
use crate::connection::RequestMessages;
use crate::types::Type;
use fallible_iterator::FallibleIterator;
use postgres_protocol::message::backend::Message;
use postgres_protocol::message::frontend;
use std::sync::{Arc, Weak};

pub(crate) enum StatementKind {
    Named(String),
    Reparse(Box<str>),
    // Rows from query_typed carry metadata but no executable statement.
    Description,
}

impl StatementKind {
    pub(crate) fn name(&self) -> &str {
        match self {
            Self::Named(name) => name,
            _ => "",
        }
    }
}

struct StatementInner {
    client: Weak<InnerClient>,
    kind: StatementKind,
    params: Vec<Type>,
    columns: Vec<Column>,
}

impl Drop for StatementInner {
    fn drop(&mut self) {
        let StatementKind::Named(name) = &self.kind else {
            return;
        };
        if let Some(client) = self.client.upgrade() {
            let buf = client.with_buf(|buf| {
                frontend::close(b'S', name, buf).unwrap();
                frontend::sync(buf);
                buf.split().freeze()
            });
            let _ = client.send(RequestMessages::Single(FrontendMessage::Raw(buf)));
        }
    }
}

/// A prepared statement.
///
/// Prepared statements can only be used with the connection that created them.
#[derive(Clone)]
pub struct Statement(Arc<StatementInner>);

impl Statement {
    pub(crate) fn new(
        inner: &Arc<InnerClient>,
        kind: StatementKind,
        params: Vec<Type>,
        columns: Vec<Column>,
    ) -> Statement {
        Statement(Arc::new(StatementInner {
            client: Arc::downgrade(inner),
            kind,
            params,
            columns,
        }))
    }

    pub(crate) fn unnamed(params: Vec<Type>, columns: Vec<Column>) -> Statement {
        Statement(Arc::new(StatementInner {
            client: Weak::new(),
            kind: StatementKind::Description,
            params,
            columns,
        }))
    }

    pub(crate) fn name(&self) -> &str {
        self.0.kind.name()
    }

    pub(crate) fn sql(&self) -> Option<&str> {
        match &self.0.kind {
            StatementKind::Reparse(sql) => Some(sql),
            _ => None,
        }
    }

    pub(crate) fn check_client(&self, client: &InnerClient) -> Result<(), Error> {
        if (client.unnamed_statements || self.sql().is_some())
            && !std::ptr::eq(self.0.client.as_ptr(), client)
        {
            return Err(Error::wrong_client());
        }
        Ok(())
    }

    pub(crate) fn check_columns(&self, message: Message) -> Result<(), Error> {
        let body = match message {
            Message::RowDescription(body) => body,
            Message::NoData if self.columns().is_empty() => return Ok(()),
            Message::NoData => return Err(Error::statement_changed()),
            _ => return Err(Error::unexpected_message()),
        };
        // Table OIDs and attribute numbers can change without altering the result type.
        let mut fields = body.fields();
        for column in self.columns() {
            let field = fields
                .next()
                .map_err(Error::parse)?
                .ok_or_else(Error::statement_changed)?;
            if field.type_oid() != column.type_().oid()
                || field.type_modifier() != column.type_modifier()
                || field.name() != column.name()
            {
                return Err(Error::statement_changed());
            }
        }
        if fields.next().map_err(Error::parse)?.is_some() {
            return Err(Error::statement_changed());
        }
        Ok(())
    }

    /// Returns the expected types of the statement's parameters.
    pub fn params(&self) -> &[Type] {
        &self.0.params
    }

    /// Returns information about the columns returned when the statement is queried.
    pub fn columns(&self) -> &[Column] {
        &self.0.columns
    }
}

impl std::fmt::Debug for Statement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> Result<(), std::fmt::Error> {
        f.debug_struct("Statement")
            .field("name", &self.name())
            .field("params", &self.0.params)
            .field("columns", &self.0.columns)
            .finish_non_exhaustive()
    }
}

/// Information about a column of a query.
#[derive(Debug)]
pub struct Column {
    pub(crate) name: String,
    pub(crate) table_oid: Option<u32>,
    pub(crate) column_id: Option<i16>,
    pub(crate) type_modifier: i32,
    pub(crate) r#type: Type,
}

impl Column {
    /// Returns the name of the column.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the OID of the underlying database table.
    pub fn table_oid(&self) -> Option<u32> {
        self.table_oid
    }

    /// Return the column ID within the underlying database table.
    pub fn column_id(&self) -> Option<i16> {
        self.column_id
    }

    /// Return the type modifier
    pub fn type_modifier(&self) -> i32 {
        self.type_modifier
    }

    /// Returns the type of the column.
    pub fn type_(&self) -> &Type {
        &self.r#type
    }
}
