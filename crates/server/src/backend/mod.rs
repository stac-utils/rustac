#[cfg(feature = "duckdb")]
mod duckdb;
pub(crate) mod memory;
#[cfg(feature = "pgstac")]
mod pgstac;

use crate::Error;
#[cfg(feature = "duckdb")]
pub use duckdb::DuckdbBackend;
pub use memory::MemoryBackend;
#[cfg(feature = "pgstac")]
pub use pgstac::PgstacBackend;
use serde_json::{Value, json};
use stac::api::{
    CollectionSearch, Collections, CollectionsClient, ItemsClient, StreamItemsClient,
    TransactionClient,
};
use std::future::Future;

/// Storage backend for a STAC API.
///
/// This trait combines [`ItemsClient`], [`CollectionsClient`],
/// [`StreamItemsClient`], and [`TransactionClient`] with backend-specific
/// capability flags.
pub trait Backend:
    ItemsClient<Error = Error>
    + CollectionsClient<Error = Error>
    + StreamItemsClient<Error = Error>
    + TransactionClient<Error = Error>
    + Clone
    + Sync
    + Send
    + 'static
{
    /// Returns true if this backend has item search capabilities.
    ///
    /// # Examples
    ///
    /// ```
    /// use stac_server::{MemoryBackend, Backend};
    ///
    /// assert!(MemoryBackend::new().has_item_search());
    /// ```
    fn has_item_search(&self) -> bool;

    /// Returns true if this backend has [filter](https://github.com/stac-api-extensions/filter) capabilities.
    ///
    /// # Examples
    ///
    /// ```
    /// use stac_server::{MemoryBackend, Backend};
    ///
    /// assert!(!MemoryBackend::new().has_filter());
    /// ```
    fn has_filter(&self) -> bool;

    /// Returns true if this backend can search collections.
    ///
    /// If true, [Backend::collection_search] must be implemented. Defaults to false.
    ///
    /// # Examples
    ///
    /// ```
    /// use stac_server::{MemoryBackend, Backend};
    ///
    /// assert!(MemoryBackend::new().has_collection_search());
    /// ```
    fn has_collection_search(&self) -> bool {
        false
    }

    /// Returns true if this backend can filter collections with CQL2.
    ///
    /// Only meaningful if [Backend::has_collection_search] is true. Defaults to false.
    fn has_collection_filter(&self) -> bool {
        false
    }

    /// Searches collections.
    ///
    /// Return a page in [Collections::collections], the totals in
    /// [Collections::number_matched], and, if there are more or earlier pages,
    /// the parameters that select them in [Collections::next] and
    /// [Collections::prev]. The server turns those into links. Links on the
    /// collections themselves are set by the server.
    fn collection_search(
        &self,
        _search: CollectionSearch,
    ) -> impl Future<Output = Result<Collections, Error>> + Send {
        async { Err(Error::Unsupported("collection search")) }
    }

    /// Returns the queryables for collection search filters.
    ///
    /// Defaults to a schema that names none.
    fn collection_queryables(&self) -> Value {
        json!({
          "$schema": "https://json-schema.org/draft/2019-09/schema",
          "type": "object",
          "title": "Queryables for collection search",
          "properties": {},
          "additionalProperties": true
        })
    }
}
