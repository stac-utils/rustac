use crate::{Backend, DEFAULT_LIMIT, Error, Result};
use chrono::{DateTime, Utc};
use futures_core::Stream;
use serde_json::{Map, Value};
use stac::api::{
    CollectionSearch, Collections, CollectionsClient, ItemCollection, ItemsClient, Search,
    StreamItemsClient, TransactionClient, stream_pages,
};
use stac::{Collection, Item};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, RwLock},
};

/// A naive backend that stores collections and items in memory.
///
/// This backend is meant to be used for testing and toy servers, not for production.
#[derive(Clone, Debug)]
pub struct MemoryBackend {
    collections: Arc<RwLock<BTreeMap<String, Collection>>>,
    items: Arc<RwLock<HashMap<String, Vec<Item>>>>,
}

impl MemoryBackend {
    /// Creates a new memory backend.
    ///
    /// # Examples
    ///
    /// ```
    /// use stac_server::MemoryBackend;
    /// let backend = MemoryBackend::new();
    /// ```
    pub fn new() -> MemoryBackend {
        MemoryBackend {
            collections: Arc::new(RwLock::new(BTreeMap::new())),
            items: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl ItemsClient for MemoryBackend {
    type Error = Error;

    async fn search(&self, mut search: Search) -> Result<ItemCollection> {
        let items = self.items.read().unwrap();
        if search.collections.is_empty() {
            search.collections = items.keys().cloned().collect();
        }
        let mut item_references = Vec::new();
        for collection in &search.collections {
            if let Some(items) = items.get(collection) {
                item_references.extend(
                    items
                        .iter()
                        .filter(|item| search.matches(item).unwrap_or_default()),
                );
            }
        }
        let limit = search.limit.unwrap_or(DEFAULT_LIMIT).try_into()?;
        let skip = search
            .additional_fields
            .get("skip")
            .and_then(|skip| {
                skip.as_u64()
                    .or_else(|| skip.as_str().and_then(|skip| skip.parse::<u64>().ok()))
            })
            .unwrap_or_default()
            .try_into()?;
        let len = item_references.len();
        let items = item_references
            .into_iter()
            .skip(skip)
            .take(limit)
            .map(|item| stac::api::Item::try_from(item.clone()).map_err(Error::from))
            .collect::<Result<Vec<_>>>()?;
        let mut item_collection = ItemCollection::new(items)?;
        if len > item_collection.items.len() + skip {
            let mut next = Map::new();
            let _ = next.insert("skip".to_string(), (skip + limit).into());
            item_collection.next = Some(next);
        }
        if skip > 0 {
            let mut prev = Map::new();
            let skip = skip.saturating_sub(limit);
            let _ = prev.insert("skip".to_string(), skip.into());
            item_collection.prev = Some(prev);
        }
        Ok(item_collection)
    }

    async fn item(&self, collection_id: &str, item_id: &str) -> Result<Option<Item>> {
        let items = self.items.read().unwrap();
        Ok(items
            .get(collection_id)
            .and_then(|items| items.iter().find(|item| item.id == item_id).cloned()))
    }
}

impl CollectionsClient for MemoryBackend {
    type Error = Error;

    async fn collections(&self) -> Result<Vec<Collection>> {
        let collections = self.collections.read().unwrap();
        Ok(collections.values().cloned().collect())
    }

    async fn collection(&self, id: &str) -> Result<Option<Collection>> {
        let collections = self.collections.read().unwrap();
        Ok(collections.get(id).cloned())
    }
}

impl TransactionClient for MemoryBackend {
    type Error = Error;

    async fn add_collection(&mut self, collection: Collection) -> Result<()> {
        let mut collections = self.collections.write().unwrap();
        let _ = collections.insert(collection.id.clone(), collection);
        Ok(())
    }

    async fn add_item(&mut self, item: Item) -> Result<()> {
        if let Some(collection_id) = item.collection.clone() {
            if CollectionsClient::collection(self, &collection_id)
                .await?
                .is_none()
            {
                Err(Error::MemoryBackend(format!(
                    "no collection with id='{collection_id}'",
                )))
            } else {
                let mut items = self.items.write().unwrap();
                items.entry(collection_id).or_default().push(item);
                Ok(())
            }
        } else {
            Err(Error::MemoryBackend(format!(
                "collection not set on item: {}",
                item.id
            )))
        }
    }
}

impl StreamItemsClient for MemoryBackend {
    type Error = Error;

    async fn search_stream(
        &self,
        search: Search,
    ) -> Result<impl Stream<Item = std::result::Result<stac::api::Item, Error>> + Send> {
        let page = ItemsClient::search(self, search.clone()).await?;
        Ok(stream_pages(self.clone(), search, page))
    }
}

impl Backend for MemoryBackend {
    fn has_item_search(&self) -> bool {
        true
    }

    fn has_filter(&self) -> bool {
        false
    }

    fn has_collection_search(&self) -> bool {
        true
    }

    fn has_collection_filter(&self) -> bool {
        true
    }

    async fn collection_search(&self, search: CollectionSearch) -> Result<Collections> {
        let matcher = CollectionMatcher::new(&search)?;
        let mut matched = Vec::new();
        for collection in self.collections.read().unwrap().values() {
            let value = serde_json::to_value(collection)?;
            if matcher.matches(collection, &value)? {
                matched.push((value, collection.clone()));
            }
        }
        let matched = sort(matched, &search);

        let limit: usize = search.limit.unwrap_or(DEFAULT_LIMIT).try_into()?;
        let skip: usize = match search.additional_fields.get("token") {
            None => 0,
            Some(token) => token
                .as_u64()
                .or_else(|| token.as_str().and_then(|token| token.parse().ok()))
                .ok_or_else(|| Error::BadRequest("token is not valid".to_string()))?
                .try_into()?,
        };
        let total = matched.len();
        let mut page = Collections::from(
            matched
                .into_iter()
                .skip(skip)
                .take(limit)
                .collect::<Vec<_>>(),
        );
        page.number_matched = Some(total as u64);
        let token =
            |skip: usize| Map::from_iter([("token".to_string(), Value::from(skip.to_string()))]);
        if skip + limit < total {
            page.next = Some(token(skip + limit));
        }
        if skip > 0 {
            page.prev = Some(token(skip.saturating_sub(limit)));
        }
        Ok(page)
    }
}

type Interval = (Option<DateTime<Utc>>, Option<DateTime<Utc>>);

/// Everything in a [CollectionSearch] that selects collections, parsed once.
struct CollectionMatcher<'a> {
    search: &'a CollectionSearch,
    datetime: Option<Interval>,
    terms: Vec<String>,
    filter: Option<cql2::Expr>,
}

impl<'a> CollectionMatcher<'a> {
    fn new(search: &'a CollectionSearch) -> Result<Self> {
        Ok(CollectionMatcher {
            search,
            datetime: search
                .datetime
                .as_deref()
                .map(stac::datetime::parse)
                .transpose()?,
            terms: search
                .q
                .iter()
                .flat_map(|q| q.split(','))
                .map(|term| term.trim().to_lowercase())
                .filter(|term| !term.is_empty())
                .collect(),
            filter: search
                .filter
                .clone()
                .map(cql2::Expr::try_from)
                .transpose()
                .map_err(|err| Error::BadRequest(format!("invalid filter: {err}")))?,
        })
    }

    fn matches(&self, collection: &Collection, value: &Value) -> Result<bool> {
        Ok(self.bbox_matches(collection)
            && self.datetime_matches(collection)
            && self.q_matches(collection)
            && self.filter_matches(value)?)
    }

    fn bbox_matches(&self, collection: &Collection) -> bool {
        let Some(query) = self.search.bbox else {
            return true;
        };
        let query_x = x_ranges(query);
        collection.extent.spatial.bbox.iter().any(|bbox| {
            bbox.ymin() <= query.ymax()
                && query.ymin() <= bbox.ymax()
                && x_ranges(*bbox)
                    .iter()
                    .any(|a| query_x.iter().any(|b| a.0 <= b.1 && b.0 <= a.1))
        })
    }

    fn datetime_matches(&self, collection: &Collection) -> bool {
        let Some((start, end)) = self.datetime else {
            return true;
        };
        let intervals = &collection.extent.temporal.interval;
        // A collection that states no extent is not excluded by one.
        intervals.is_empty()
            || intervals.iter().any(|[from, to]| {
                !matches!((start, to), (Some(start), Some(to)) if to < &start)
                    && !matches!((end, from), (Some(end), Some(from)) if from > &end)
            })
    }

    fn q_matches(&self, collection: &Collection) -> bool {
        if self.terms.is_empty() {
            return true;
        }
        let haystack = format!(
            "{} {} {}",
            collection.title.as_deref().unwrap_or_default(),
            collection.description,
            collection.keywords.as_deref().unwrap_or_default().join(" "),
        )
        .to_lowercase();
        self.terms.iter().any(|term| haystack.contains(term))
    }

    fn filter_matches(&self, value: &Value) -> Result<bool> {
        match &self.filter {
            None => Ok(true),
            Some(expr) => expr
                .clone()
                .matches(Some(value))
                .map_err(|err| Error::BadRequest(format!("invalid filter: {err}"))),
        }
    }
}

/// A bbox as longitude ranges: two if it crosses the antimeridian.
fn x_ranges(bbox: stac::Bbox) -> Vec<(f64, f64)> {
    if bbox.xmin() <= bbox.xmax() {
        vec![(bbox.xmin(), bbox.xmax())]
    } else {
        vec![(bbox.xmin(), 180.0), (-180.0, bbox.xmax())]
    }
}

/// Sorts by each `sortby` field in turn, then by id so pages are stable. A missing value
/// sorts last in either direction.
fn sort(mut matched: Vec<(Value, Collection)>, search: &CollectionSearch) -> Vec<Collection> {
    let key = |value: &Value, i: usize| {
        value
            .get(&search.sortby[i].field)
            .cloned()
            .unwrap_or(Value::Null)
    };
    matched.sort_by(|(av, ac), (bv, bc)| {
        for (i, sortby) in search.sortby.iter().enumerate() {
            let order = match (key(av, i), key(bv, i)) {
                (Value::Null, Value::Null) => std::cmp::Ordering::Equal,
                (Value::Null, _) => return std::cmp::Ordering::Greater,
                (_, Value::Null) => return std::cmp::Ordering::Less,
                (Value::Number(a), Value::Number(b)) => a
                    .as_f64()
                    .partial_cmp(&b.as_f64())
                    .unwrap_or(std::cmp::Ordering::Equal),
                (a, b) => a.to_string().cmp(&b.to_string()),
            };
            let order = match sortby.direction {
                stac::api::Direction::Ascending => order,
                stac::api::Direction::Descending => order.reverse(),
            };
            if order.is_ne() {
                return order;
            }
        }
        ac.id.cmp(&bc.id)
    });
    matched
        .into_iter()
        .map(|(_, collection)| collection)
        .collect()
}

impl Default for MemoryBackend {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use stac::api::{Filter, Items, Sortby, StreamCollectionsClient};

    async fn populated_backend() -> MemoryBackend {
        let mut backend = MemoryBackend::new();
        backend
            .add_collection(Collection::new("collection-id", "a description"))
            .await
            .unwrap();
        backend
            .add_item(Item::new("item-a").collection("collection-id"))
            .await
            .unwrap();
        backend
            .add_item(Item::new("item-b").collection("collection-id"))
            .await
            .unwrap();
        backend
            .add_item(Item::new("item-c").collection("collection-id"))
            .await
            .unwrap();
        backend
    }

    #[tokio::test]
    async fn stream_items_across_pages_with_real_backend() {
        let backend = populated_backend().await;
        let search = Search::default().limit(1u64);
        let items = backend.collect_items(search).await.unwrap();
        assert_eq!(items.len(), 3);
    }

    #[tokio::test]
    async fn item_count_uses_streaming_path() {
        let backend = populated_backend().await;
        let search = Search::default().limit(1u64);
        let count = backend.item_count(search).await.unwrap();
        assert_eq!(count, 3);
    }

    #[tokio::test]
    async fn search_honors_numeric_skip_token() {
        let backend = populated_backend().await;
        let mut search = Search::default().limit(1u64);
        let _ = search
            .additional_fields
            .insert("skip".to_string(), 1.into());

        let page = backend.search(search).await.unwrap();

        assert_eq!(page.items.len(), 1);
        assert_eq!(
            page.items[0].get("id").and_then(|value| value.as_str()),
            Some("item-b")
        );
    }

    #[tokio::test]
    async fn collections_stream_with_real_backend() {
        let backend = populated_backend().await;
        let collections = backend.collect_collections().await.unwrap();
        assert_eq!(collections.len(), 1);
        assert_eq!(collections[0].id, "collection-id");
        let items = backend
            .items("collection-id", Items::default())
            .await
            .unwrap();
        assert_eq!(items.items.len(), 3);
    }

    /// `alpha`: Europe, 2020; `beta`: the Pacific across the antimeridian, 2022 onwards;
    /// `gamma`: Africa, no end.
    pub(crate) async fn searchable_backend() -> MemoryBackend {
        fn collection(
            id: &str,
            title: &str,
            keywords: &[&str],
            license: &str,
            bbox: [f64; 4],
            interval: [Option<&str>; 2],
        ) -> Collection {
            let mut collection = Collection::new(id, format!("About {title}"));
            collection.title = Some(title.to_string());
            collection.keywords = Some(keywords.iter().map(|k| k.to_string()).collect());
            collection.license = license.to_string();
            collection.extent.spatial.bbox =
                vec![stac::Bbox::new(bbox[0], bbox[1], bbox[2], bbox[3])];
            collection.extent.temporal.interval =
                vec![interval.map(|d| d.map(|d| d.parse().unwrap()))];
            collection
        }
        let mut backend = MemoryBackend::new();
        for collection in [
            collection(
                "alpha",
                "Alpine Elevation",
                &["dem", "elevation"],
                "CC-BY-4.0",
                [5.0, 44.0, 15.0, 48.0],
                [Some("2020-01-01T00:00:00Z"), Some("2020-12-31T00:00:00Z")],
            ),
            collection(
                "beta",
                "Pacific Currents",
                &["ocean"],
                "MIT",
                [170.0, -20.0, -170.0, 20.0],
                [Some("2022-01-01T00:00:00Z"), None],
            ),
            collection(
                "gamma",
                "Sahel Rainfall",
                &["climate", "elevation"],
                "CC-BY-4.0",
                [-18.0, 10.0, 30.0, 20.0],
                [Some("2015-01-01T00:00:00Z"), None],
            ),
        ] {
            backend.add_collection(collection).await.unwrap();
        }
        backend
    }

    async fn ids(backend: &MemoryBackend, search: CollectionSearch) -> Vec<String> {
        backend
            .collection_search(search)
            .await
            .unwrap()
            .collections
            .into_iter()
            .map(|c| c.id)
            .collect()
    }

    #[tokio::test]
    async fn collection_search_q() {
        let backend = searchable_backend().await;
        let q = |q: &str| CollectionSearch {
            q: Some(q.to_string()),
            ..Default::default()
        };
        assert_eq!(ids(&backend, q("elevation")).await, ["alpha", "gamma"]);
        assert_eq!(ids(&backend, q("OCEAN, rainfall")).await, ["beta", "gamma"]);
        assert!(ids(&backend, q("nothing")).await.is_empty());
    }

    #[tokio::test]
    async fn collection_search_bbox() {
        let backend = searchable_backend().await;
        let bbox = |b: [f64; 4]| CollectionSearch {
            bbox: Some(stac::Bbox::new(b[0], b[1], b[2], b[3])),
            ..Default::default()
        };
        assert_eq!(
            ids(&backend, bbox([0.0, 40.0, 10.0, 50.0])).await,
            ["alpha"]
        );
        assert_eq!(
            ids(&backend, bbox([0.0, 15.0, 10.0, 50.0])).await,
            ["alpha", "gamma"]
        );
        // Across the antimeridian, on either side of it.
        assert_eq!(
            ids(&backend, bbox([175.0, 0.0, -175.0, 5.0])).await,
            ["beta"]
        );
        assert_eq!(
            ids(&backend, bbox([-175.0, 0.0, -172.0, 5.0])).await,
            ["beta"]
        );
        assert!(
            ids(&backend, bbox([-100.0, -60.0, -90.0, -50.0]))
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn collection_search_datetime() {
        let backend = searchable_backend().await;
        let datetime = |d: &str| CollectionSearch {
            datetime: Some(d.to_string()),
            ..Default::default()
        };
        assert_eq!(
            ids(&backend, datetime("2020-06-01T00:00:00Z")).await,
            ["alpha", "gamma"]
        );
        assert_eq!(
            ids(
                &backend,
                datetime("2021-01-01T00:00:00Z/2021-12-31T00:00:00Z")
            )
            .await,
            ["gamma"]
        );
        assert_eq!(
            ids(&backend, datetime("2023-01-01T00:00:00Z/..")).await,
            ["beta", "gamma"]
        );
    }

    #[tokio::test]
    async fn collection_search_filter() {
        let backend = searchable_backend().await;
        let filter = |f: &str| CollectionSearch {
            filter: Some(Filter::Cql2Text(f.to_string())),
            ..Default::default()
        };
        assert_eq!(
            ids(&backend, filter("license = 'CC-BY-4.0'")).await,
            ["alpha", "gamma"]
        );
        assert_eq!(
            ids(&backend, filter("license = 'MIT' OR title LIKE 'Sahel%'")).await,
            ["beta", "gamma"]
        );
        assert!(matches!(
            backend.collection_search(filter("license =")).await,
            Err(Error::BadRequest(_))
        ));
    }

    #[tokio::test]
    async fn collection_search_sort_and_page() {
        let backend = searchable_backend().await;
        let search = CollectionSearch {
            sortby: vec![Sortby::desc("title")],
            limit: Some(2),
            ..Default::default()
        };
        let page = backend.collection_search(search.clone()).await.unwrap();
        let titles: Vec<_> = page.collections.iter().map(|c| c.id.as_str()).collect();
        assert_eq!(titles, ["gamma", "beta"]);
        assert_eq!(page.number_matched, Some(3));
        assert_eq!(page.next.as_ref().unwrap()["token"], "2");
        assert!(page.prev.is_none());

        let mut second = search;
        let _ = second
            .additional_fields
            .insert("token".to_string(), "2".into());
        let page = backend.collection_search(second).await.unwrap();
        assert_eq!(page.collections.len(), 1);
        assert_eq!(page.collections[0].id, "alpha");
        assert!(page.next.is_none());
        assert_eq!(page.prev.as_ref().unwrap()["token"], "0");
    }
}
