mod clp_io_config;
pub use clp_io_config::*;

mod compression;
mod extraction;
pub mod ingestion;
mod search;

pub use compression::*;
pub use extraction::*;
pub use search::*;

/// Marker identifying a published top-N result set in its MongoDB collection.
pub const HITS_READY_MARKER_ID: &str = "__clp_hits_ready";

/// Returns the MongoDB filter selecting stored search hits.
#[must_use]
pub fn search_document_filter() -> mongodb::bson::Document {
    mongodb::bson::doc! {
        "_id": { "$type": "object" },
        "_id.log_event_idx": { "$type": ["int", "long"] },
        "_id.timestamp": { "$exists": false },
        "count": { "$exists": false },
    }
}
