pub mod ades;
pub mod attach;
pub mod comets;
pub mod cosmology;
pub mod css;
pub mod cutouts;
pub mod data;
pub mod db;
pub mod derive_avro_schema;
pub mod digest2;
pub mod discovery;
pub mod enums;
pub mod fast;
pub mod fits;
pub mod gp_fit;
pub mod gpu;
pub mod heliolinc;
pub mod host;
pub mod identify;
pub mod ingest_stats;
pub mod lightcurve_fits;
pub mod lightcurves;
pub mod linking;
pub mod microlensing;
pub mod moc;
pub mod mpcorb;
pub mod nbody;
pub mod o11y;
pub mod orbit_fit;
pub mod outburst;
pub mod parser;
pub mod phase_curve;
pub mod retry;
pub mod skymap_search;
pub mod spacecraft;
pub mod spatial;
pub mod sso_geometry;
pub mod stacks;
pub mod testing;
pub mod thor;
pub mod tns;
pub mod track_results;
pub mod tracks;
pub mod variability;
pub mod vsop87;
pub mod worker;
pub mod ztf_images;

/// A BSON number as `f64`, whatever width it was written at.
///
/// Mongo stores an integer-valued double as an int, so a reader that accepts
/// only `Double` silently drops values that were written as floats.
pub fn bson_number(value: &mongodb::bson::Bson) -> Option<f64> {
    match value {
        mongodb::bson::Bson::Double(v) => Some(*v),
        mongodb::bson::Bson::Int32(v) => Some(*v as f64),
        mongodb::bson::Bson::Int64(v) => Some(*v as f64),
        _ => None,
    }
}
