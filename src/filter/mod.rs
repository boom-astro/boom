mod argus;
mod askap;
mod base;
mod decam;
mod fields;
mod lsst;
mod roman;
mod shared_aux;
pub mod simulation;
mod spectra;
mod winter;
mod ztf;

pub use argus::{build_argus_filter_pipeline, ArgusFilterWorker};
pub use askap::{build_askap_filter_pipeline, AskapFilterWorker};
pub use base::{
    alert_to_avro_bytes, build_filter_pipeline, build_loaded_filter, build_loaded_filters,
    create_producer, load_alert_schema, load_schema, reject_unknown_candidate_fields, run_filter,
    run_filter_worker, send_alert_to_kafka, to_avro_bytes, uses_field_in_filter,
    validate_filter_pipeline, watchlist_projections, Alert, AlertHostGalaxy, AlertSpectrum, Filter,
    FilterError, FilterResults, FilterVersion, FilterWorker, FilterWorkerError, LoadedFilter,
    Origin, Photometry, SurveyMatch, SurveyMatches, SURVEYS_REQUIRING_PERMISSIONS,
    VALID_ZTF_PROGRAMIDS,
};
use base::{
    parse_programid_candid_tuple, record_filter_result, update_aliases_index_multiple,
    without_track_filters, Classification,
};
use decam::{
    add_decam_survey_match, build_decam_aux_data, decam_survey_match,
    insert_decam_aux_pipeline_if_needed, survey_match_projection, DecamMatch,
};
pub use decam::{
    build_decam_alerts, build_decam_filter_pipeline, create_decam_filter_alert_pipeline,
    DecamFilterWorker,
};
pub use fields::{find_unknown_field, DocumentShape};
pub use lsst::{
    build_lsst_alerts, build_lsst_filter_pipeline, create_lsst_filter_alert_pipeline,
    LsstFilterWorker,
};
use lsst::{build_lsst_aux_data, insert_lsst_aux_pipeline_if_needed, lsst_survey_match};
pub use roman::{build_roman_filter_pipeline, RomanFilterWorker};
use shared_aux::{aux_lookup, run_filters};
pub use spectra::{
    build_spectra_alerts, build_spectra_filter_pipeline, create_spectra_filter_alert_pipeline,
    SpectraFilterWorker,
};
pub use winter::{
    build_winter_alerts, build_winter_filter_pipeline, create_winter_filter_alert_pipeline,
    WinterFilterWorker,
};
pub use ztf::{build_ztf_alerts, build_ztf_filter_pipeline, ztf_results_pipeline, ZtfFilterWorker};
use ztf::{build_ztf_aux_data, insert_ztf_aux_pipeline_if_needed, ztf_survey_match};
