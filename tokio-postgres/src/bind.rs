use crate::client::InnerClient;
use crate::types::BorrowToSql;
use crate::{Error, Portal, Statement, query};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT_ID: AtomicUsize = AtomicUsize::new(0);

pub async fn bind<P, I>(
    client: &Arc<InnerClient>,
    statement: Statement,
    params: I,
) -> Result<Portal, Error>
where
    P: BorrowToSql,
    I: IntoIterator<Item = P>,
    I::IntoIter: ExactSizeIterator,
{
    let name = format!("p{}", NEXT_ID.fetch_add(1, Ordering::SeqCst));
    let buf = query::encode(client, &statement, params, query::Target::Portal(&name))?;
    let mut responses = query::start(client, buf).await?;

    let portal = Portal::new(client, name, statement);
    if client.unnamed_statements {
        portal.statement().check_columns(responses.next().await?)?;
    }
    Ok(portal)
}
