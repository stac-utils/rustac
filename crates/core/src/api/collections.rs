use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use stac::{Collection, Link};
use stac_derive::{Links, SelfHref};

/// Object containing an array of collections and an array of links.
#[derive(Debug, Serialize, Deserialize, SelfHref, Links)]
pub struct Collections {
    /// The [Collection] objects in the [stac::Catalog].
    pub collections: Vec<Collection>,

    /// The [stac::Link] relations.
    pub links: Vec<Link>,

    /// The number of collections that matched a search, across all pages.
    #[serde(skip_serializing_if = "Option::is_none", rename = "numberMatched")]
    pub number_matched: Option<u64>,

    /// The number of collections in this page.
    #[serde(skip_serializing_if = "Option::is_none", rename = "numberReturned")]
    pub number_returned: Option<u64>,

    /// Additional fields.
    #[serde(flatten)]
    pub additional_fields: Map<String, Value>,

    /// Pagination parameters for the next page, set by a search backend and
    /// turned into a link by the server.
    #[serde(skip)]
    pub next: Option<Map<String, Value>>,

    /// Pagination parameters for the previous page.
    #[serde(skip)]
    pub prev: Option<Map<String, Value>>,

    #[serde(skip)]
    self_href: Option<String>,
}

impl From<Vec<Collection>> for Collections {
    fn from(collections: Vec<Collection>) -> Collections {
        Collections {
            collections,
            links: Vec::new(),
            number_matched: None,
            number_returned: None,
            additional_fields: Map::new(),
            next: None,
            prev: None,
            self_href: None,
        }
    }
}
