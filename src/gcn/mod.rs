//! GCN notices: the Kafka consumer, a parser per supported topic, and the
//! `gcn_events` collection they are stored in.
//!
//! One document per trigger, keyed `<source>:<trigger_id>`. A later notice for
//! the same trigger (an LVK update, a Fermi GBM ground position) replaces the
//! stored one, and an older notice arriving late is dropped.

pub mod consumer;
pub mod notices;
pub mod store;

pub use consumer::GcnConsumer;
pub use notices::{decode_notice, is_supported_topic, NoticeError};
pub use store::{initialize_gcn_indexes, store_event, Stored, GCN_EVENTS_COLLECTION};

use mongodb::bson::Document;

/// Topics consumed unless the config names others.
pub const DEFAULT_TOPICS: &[&str] = &[
    "igwn.gwalert",
    "gcn.classic.voevent.FERMI_GBM_FLT_POS",
    "gcn.classic.voevent.FERMI_GBM_GND_POS",
    "gcn.classic.voevent.FERMI_GBM_FIN_POS",
    "gcn.classic.voevent.FERMI_GBM_SUBTHRESH",
    "gcn.notices.icecube.gold_bronze_track_alerts",
    "gcn.notices.icecube.lvk_nu_track_search",
    "gcn.notices.chime.frb",
    "gcn.notices.dsa110.frb",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Lvk,
    FermiGbm,
    /// Subthreshold triggers number separately from the onboard ones.
    FermiGbmSubthreshold,
    IceCube,
    /// IceCube's coincidence search on an LVK superevent, keyed by that superevent.
    IceCubeLvk,
    ChimeFrb,
    Dsa110Frb,
}

impl Source {
    pub fn as_str(self) -> &'static str {
        match self {
            Source::Lvk => "LVK",
            Source::FermiGbm => "Fermi-GBM",
            Source::FermiGbmSubthreshold => "Fermi-GBM-Subthreshold",
            Source::IceCube => "IceCube",
            Source::IceCubeLvk => "IceCube-LVK",
            Source::ChimeFrb => "CHIME-FRB",
            Source::Dsa110Frb => "DSA110-FRB",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Localization {
    /// A position and the error radius the instrument reported.
    Circle { ra: f64, dec: f64, radius_deg: f64 },
    /// A HEALPix skymap, as the FITS file the notice carried.
    Skymap(Vec<u8>),
}

/// One notice, normalized across sources.
#[derive(Debug, Clone, PartialEq)]
pub struct GcnEvent {
    pub source: Source,
    pub trigger_id: String,
    /// The upstream stage or alert type, e.g. `PRELIMINARY` or `FLT_POS`.
    pub notice_type: String,
    pub topic: String,
    /// `None` only for an LVK retraction, which carries no event.
    pub trigger_jd: Option<f64>,
    /// When the notice was issued; orders notices for the same trigger.
    pub notice_jd: f64,
    pub retracted: bool,
    pub localization: Option<Localization>,
    /// The notice's own fields, minus any inline skymap.
    pub properties: Document,
}

impl GcnEvent {
    pub fn id(&self) -> String {
        format!("{}:{}", self.source.as_str(), self.trigger_id)
    }
}
