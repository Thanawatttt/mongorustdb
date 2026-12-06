use crate::session::SessionState;
use crate::Server;
use aggregation::{LookupResolver, PipelineContext};
use bson::Document;
use query_engine::QueryError;

/// Bridges aggregation `$lookup` to the storage engine, including
/// transaction-local changes when a session is supplied.
pub struct ServerLookup<'a> {
    pub server: &'a Server,
    pub session: Option<&'a SessionState>,
}

impl LookupResolver for ServerLookup<'_> {
    fn lookup(
        &self,
        database: &str,
        collection: &str,
        pipeline: &[Document],
        variables: &Document,
    ) -> Result<Vec<Document>, QueryError> {
        let input = match self.session {
            Some(session) => self.server.visible_documents(session, database, collection),
            None => self.server.load_stored_documents(database, collection),
        };
        let context = PipelineContext::new(database).with_resolver(self);
        aggregation::run_with_variables(pipeline, input, &context, variables)
    }
}

