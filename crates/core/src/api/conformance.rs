use serde::{Deserialize, Serialize};

/// The core conformance uri.
pub const CORE_URI: &str = "https://api.stacspec.org/v1.0.0/core";

/// The features conformance uri.
pub const FEATURES_URI: &str = "https://api.stacspec.org/v1.0.0/ogcapi-features";

/// The collections conformance uri.
pub const COLLECTIONS_URI: &str = "https://api.stacspec.org/v1.0.0/collections";

/// The OGC API - Features - Part 1 Requirements Class Core uri
pub const OGC_API_FEATURES_URI: &str =
    "http://www.opengis.net/spec/ogcapi-features-1/1.0/conf/core";

/// The GeoJSON spec conformance uri.
pub const GEOJSON_URI: &str = "http://www.opengis.net/spec/ogcapi-features-1/1.0/conf/geojson";

/// The item search conformance uri.
pub const ITEM_SEARCH_URI: &str = "https://api.stacspec.org/v1.0.0/item-search";

/// The filter conformance uris.
pub const FILTER_URIS: [&str; 5] = [
    "http://www.opengis.net/spec/ogcapi-features-3/1.0/conf/filter",
    "http://www.opengis.net/spec/cql2/1.0/conf/basic-cql2",
    "https://api.stacspec.org/v1.0.0-rc.3/item-search#filter",
    "http://www.opengis.net/spec/cql2/1.0/conf/cql2-text",
    "http://www.opengis.net/spec/cql2/1.0/conf/cql2-json",
];

/// The conformance classes for [collection
/// search](https://github.com/stac-api-extensions/collection-search): core,
/// free-text, sort, and the OGC API - Common simple query it builds on.
pub const COLLECTION_SEARCH_URIS: [&str; 4] = [
    "https://api.stacspec.org/v1.0.0/collection-search",
    "http://www.opengis.net/spec/ogcapi-common-2/1.0/conf/simple-query",
    "https://api.stacspec.org/v1.0.0-rc.1/collection-search#free-text",
    "https://api.stacspec.org/v1.1.0/collection-search#sort",
];

/// The conformance classes for [filtering
/// collections](https://github.com/stac-api-extensions/collection-search#filter).
pub const COLLECTION_SEARCH_FILTER_URIS: [&str; 4] = [
    "https://api.stacspec.org/v1.0.0-rc.4/collection-search#filter",
    "http://www.opengis.net/spec/ogcapi-features-3/1.0/conf/filter",
    "http://www.opengis.net/spec/cql2/1.0/conf/cql2-text",
    "http://www.opengis.net/spec/cql2/1.0/conf/cql2-json",
];

/// To support "generic" clients that want to access multiple OGC API Features
/// implementations - and not "just" a specific API / server, the server has to
/// declare the conformance classes it implements and conforms to.
#[derive(Debug, Serialize, Deserialize)]
pub struct Conformance {
    /// The conformance classes it implements and conforms to.
    #[serde(rename = "conformsTo")]
    pub conforms_to: Vec<String>,
}

impl Conformance {
    /// Creates a new conformance structure with only the core conformance class.
    ///
    /// # Examples
    ///
    /// ```
    /// use stac::api::Conformance;
    /// let conformance = Conformance::new();
    /// ```
    pub fn new() -> Conformance {
        Conformance {
            conforms_to: vec![CORE_URI.to_string()],
        }
    }

    /// Adds
    /// [ogcapi-features](https://github.com/radiantearth/stac-api-spec/tree/release/v1.0.0/ogcapi-features)
    /// conformance classes.
    ///
    /// # Examples
    ///
    /// ```
    /// use stac::api::Conformance;
    /// let conformance = Conformance::new().ogcapi_features();
    /// ```
    pub fn ogcapi_features(mut self) -> Conformance {
        self.conforms_to.push(FEATURES_URI.to_string());
        self.conforms_to.push(COLLECTIONS_URI.to_string());
        self.conforms_to.push(OGC_API_FEATURES_URI.to_string());
        self.conforms_to.push(GEOJSON_URI.to_string());
        self
    }

    /// Adds
    /// [item search](https://github.com/radiantearth/stac-api-spec/tree/release/v1.0.0/item-search)
    /// conformance class.
    ///
    /// # Examples
    ///
    /// ```
    /// use stac::api::Conformance;
    /// let conformance = Conformance::new().item_search();
    /// ```
    pub fn item_search(mut self) -> Conformance {
        self.conforms_to.push(ITEM_SEARCH_URI.to_string());
        self
    }

    /// Adds [filter](https://github.com/stac-api-extensions/filter) conformance
    /// class.
    ///
    /// # Examples
    ///
    /// ```
    /// use stac::api::Conformance;
    /// let conformance = Conformance::new().item_search();
    /// ```
    pub fn filter(mut self) -> Conformance {
        self.add(&FILTER_URIS);
        self
    }

    /// Adds each uri that is not already listed, so that classes shared by two
    /// extensions (e.g. the CQL2 ones) appear once whichever is added first.
    fn add(&mut self, uris: &[&str]) {
        for uri in uris {
            if !self.conforms_to.iter().any(|existing| existing == uri) {
                self.conforms_to.push(uri.to_string());
            }
        }
    }

    /// Adds the collection search conformance classes.
    ///
    /// # Examples
    ///
    /// ```
    /// use stac::api::{Conformance, COLLECTION_SEARCH_URIS};
    ///
    /// let conformance = Conformance::new().collection_search();
    /// assert!(conformance.conforms_to.contains(&COLLECTION_SEARCH_URIS[0].to_string()));
    /// ```
    pub fn collection_search(mut self) -> Conformance {
        self.add(&COLLECTION_SEARCH_URIS);
        self
    }

    /// Adds the collection search filter conformance classes.
    ///
    /// Classes that [Conformance::filter] also adds are not listed twice.
    ///
    /// # Examples
    ///
    /// ```
    /// use stac::api::Conformance;
    ///
    /// let conformance = Conformance::new().filter().collection_search_filter();
    /// let mut uris = conformance.conforms_to.clone();
    /// uris.sort();
    /// uris.dedup();
    /// assert_eq!(uris.len(), conformance.conforms_to.len());
    /// ```
    pub fn collection_search_filter(mut self) -> Conformance {
        self.add(&COLLECTION_SEARCH_FILTER_URIS);
        self
    }
}

impl Default for Conformance {
    fn default() -> Self {
        Self::new()
    }
}
