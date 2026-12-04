use super::{Filter, Items, Result, Sortby};
use crate::Error;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use stac::Bbox;

/// Parameters for searching collections, from the [STAC API collection search
/// extension](https://github.com/stac-api-extensions/collection-search).
///
/// This is the typed form; [GetCollectionSearch] is the query-string form.
///
/// # Examples
///
/// ```
/// use stac::api::CollectionSearch;
///
/// let search = CollectionSearch {
///     q: Some("elevation,dem".to_string()),
///     limit: Some(10),
///     ..Default::default()
/// };
/// ```
#[derive(Clone, Default, Debug, Serialize, Deserialize, PartialEq)]
pub struct CollectionSearch {
    /// The maximum number of collections to return.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,

    /// Collections whose spatial extent intersects this bounding box.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bbox: Option<Bbox>,

    /// Collections whose temporal extent intersects this datetime or interval.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub datetime: Option<String>,

    /// Free-text search: comma-separated terms, any of which may match.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub q: Option<String>,

    /// Sort order.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub sortby: Vec<Sortby>,

    /// A CQL2 filter.
    #[serde(skip_serializing_if = "Option::is_none", flatten)]
    pub filter: Option<Filter>,

    /// Additional fields, e.g. pagination tokens.
    #[serde(flatten)]
    pub additional_fields: Map<String, Value>,
}

/// The query-string form of [CollectionSearch].
#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub struct GetCollectionSearch {
    /// The maximum number of collections to return.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<String>,

    /// A comma-separated bounding box.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bbox: Option<String>,

    /// A datetime or interval.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub datetime: Option<String>,

    /// Comma-separated free-text terms.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub q: Option<String>,

    /// Comma-separated sort fields, `-` prefixed for descending.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sortby: Option<String>,

    /// The filter language, `cql2-text` (the default) or `cql2-json`.
    #[serde(skip_serializing_if = "Option::is_none", rename = "filter-lang")]
    pub filter_lang: Option<String>,

    /// The filter expression.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,

    /// Additional fields, e.g. pagination tokens.
    #[serde(flatten)]
    pub additional_fields: IndexMap<String, String>,
}

impl CollectionSearch {
    /// Checks the bbox, datetime, limit and sort fields. A bbox may cross the
    /// antimeridian (`xmin > xmax`).
    ///
    /// # Examples
    ///
    /// ```
    /// use stac::api::CollectionSearch;
    ///
    /// let search = CollectionSearch {
    ///     datetime: Some("2024-02-01T00:00:00Z/2024-01-01T00:00:00Z".to_string()),
    ///     ..Default::default()
    /// };
    /// assert!(search.valid().is_err());
    /// ```
    pub fn valid(self) -> Result<CollectionSearch> {
        if self.limit == Some(0) {
            return Err(Error::InvalidSearch("limit must be at least 1"));
        }
        if self.sortby.iter().any(|sortby| sortby.field.is_empty()) {
            return Err(Error::InvalidSearch("sortby has an empty field name"));
        }
        // `Bbox::is_valid` rejects xmin > xmax, which the spec allows for a box that crosses
        // the antimeridian, so only the other axes are checked here.
        if let Some(bbox) = self.bbox {
            let bounds = Vec::<f64>::from(bbox);
            let (min, max) = bounds.split_at(bounds.len() / 2);
            if bounds.iter().any(|v| !v.is_finite())
                || min[1..].iter().zip(&max[1..]).any(|(min, max)| min > max)
            {
                return Err(Error::InvalidBbox(bounds, "invalid bbox"));
            }
        }
        let items = Items {
            datetime: self.datetime.clone(),
            ..Default::default()
        };
        let _ = items.valid()?;
        Ok(self)
    }
}

impl TryFrom<GetCollectionSearch> for CollectionSearch {
    type Error = Error;

    fn try_from(get: GetCollectionSearch) -> Result<CollectionSearch> {
        let bbox = get
            .bbox
            .map(|value| {
                value
                    .split(',')
                    .map(|s| s.parse::<f64>().map_err(Error::from))
                    .collect::<Result<Vec<f64>>>()
                    .and_then(Bbox::try_from)
            })
            .transpose()?;
        let sortby = get
            .sortby
            .map(|s| {
                // `sortby=a,` and `sortby=` name no field to sort by there.
                s.split(',')
                    .filter(|s| !s.is_empty())
                    .map(|s| s.parse().expect("infallible"))
                    .collect()
            })
            .unwrap_or_default();
        let filter = match (get.filter, get.filter_lang.as_deref()) {
            (None, _) => None,
            (Some(text), None | Some("cql2-text")) => Some(Filter::Cql2Text(text)),
            (Some(json), Some("cql2-json")) => Some(Filter::Cql2Json(serde_json::from_str(&json)?)),
            (Some(_), Some(_)) => return Err(Error::Unimplemented("filter-lang")),
        };
        Ok(CollectionSearch {
            limit: get.limit.map(|limit| limit.parse()).transpose()?,
            bbox,
            datetime: get.datetime,
            q: get.q,
            sortby,
            filter,
            additional_fields: get
                .additional_fields
                .into_iter()
                .map(|(key, value)| (key, Value::String(value)))
                .collect(),
        })
    }
}

impl TryFrom<CollectionSearch> for GetCollectionSearch {
    type Error = Error;

    fn try_from(search: CollectionSearch) -> Result<GetCollectionSearch> {
        let (filter, filter_lang) = match search.filter {
            None => (None, None),
            Some(filter) => match filter.into_cql2_text()? {
                Filter::Cql2Text(text) => (Some(text), Some("cql2-text".to_string())),
                Filter::Cql2Json(_) => unreachable!("into_cql2_text returns text"),
            },
        };
        Ok(GetCollectionSearch {
            limit: search.limit.map(|n| n.to_string()),
            bbox: search.bbox.map(|bbox| {
                Vec::<f64>::from(bbox)
                    .iter()
                    .map(f64::to_string)
                    .collect::<Vec<_>>()
                    .join(",")
            }),
            datetime: search.datetime,
            q: search.q,
            sortby: (!search.sortby.is_empty()).then(|| {
                search
                    .sortby
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(",")
            }),
            filter_lang,
            filter,
            additional_fields: search
                .additional_fields
                .into_iter()
                .map(|(key, value)| {
                    let text = value
                        .as_str()
                        .map_or_else(|| value.to_string(), str::to_owned);
                    (key, text)
                })
                .collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn get_round_trip() {
        let get = GetCollectionSearch {
            limit: Some("5".into()),
            bbox: Some("-10,35,30,60".into()),
            datetime: Some("2020-01-01T00:00:00Z/..".into()),
            q: Some("dem,elevation".into()),
            sortby: Some("-updated,title".into()),
            filter: Some("license = 'CC-BY-4.0'".into()),
            additional_fields: [("token".to_string(), "20".to_string())].into(),
            ..Default::default()
        };
        let search = CollectionSearch::try_from(get).unwrap().valid().unwrap();
        assert_eq!(search.limit, Some(5));
        assert_eq!(
            search.sortby,
            vec![Sortby::desc("updated"), Sortby::asc("title")]
        );
        assert_eq!(search.additional_fields["token"], "20");
        let get = GetCollectionSearch::try_from(search).unwrap();
        assert_eq!(get.bbox.as_deref(), Some("-10,35,30,60"));
        assert_eq!(get.filter_lang.as_deref(), Some("cql2-text"));
        assert_eq!(get.additional_fields["token"], "20");
    }

    #[test]
    fn unknown_filter_lang_is_rejected() {
        let get = GetCollectionSearch {
            filter: Some("{}".into()),
            filter_lang: Some("cql-json".into()),
            ..Default::default()
        };
        assert!(CollectionSearch::try_from(get).is_err());
    }

    #[test]
    fn invalid_bbox_and_datetime() {
        let search = CollectionSearch {
            datetime: Some("2024-02-01T00:00:00Z/2024-01-01T00:00:00Z".into()),
            ..Default::default()
        };
        assert!(search.valid().is_err());
        let get = GetCollectionSearch {
            bbox: Some("1,2,3".into()),
            ..Default::default()
        };
        assert!(CollectionSearch::try_from(get).is_err());
        let search = CollectionSearch {
            bbox: Some(Bbox::try_from(vec![0., 10., 1., 5.]).unwrap()),
            ..Default::default()
        };
        assert!(search.valid().is_err());
    }

    #[test]
    fn limit_and_sortby_are_checked() {
        let from = |get: GetCollectionSearch| CollectionSearch::try_from(get).unwrap();
        let sortby = |s: &str| GetCollectionSearch {
            sortby: Some(s.to_string()),
            ..Default::default()
        };
        // Empty segments are dropped, so these name no sort at all.
        assert!(from(sortby("")).sortby.is_empty());
        assert_eq!(from(sortby("title,")).sortby, vec![Sortby::asc("title")]);
        // A bare direction has no field.
        assert!(from(sortby("-")).valid().is_err());
        let limit = |n| CollectionSearch {
            limit: Some(n),
            ..Default::default()
        };
        assert!(limit(0).valid().is_err());
        assert!(limit(1).valid().is_ok());
    }

    #[test]
    fn bbox_may_cross_the_antimeridian() {
        let search = CollectionSearch {
            bbox: Some(Bbox::try_from(vec![170., -20., -170., 20.]).unwrap()),
            ..Default::default()
        };
        assert!(search.valid().is_ok());
    }
}
