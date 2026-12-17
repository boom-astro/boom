//! GCN notices: the Kafka consumer, a parser per supported topic, and the
//! collections they are stored in, laid out as SkyPortal lays them out.
//!
//! - `gcn_events`: one per event, keyed by `dateobs` (the trigger time to the
//!   nearest second), with the aliases (`IGWN#S250101a`, `FERMI#bn250101123`) and
//!   tags its notices carry. A notice joins the event sharing one of its
//!   aliases, else the event at its `dateobs`.
//! - `gcn_notices`: every notice, with its content and parsed properties.
//! - `gcn_localizations`: every distinct skymap or error circle, with the
//!   notices that carried it.
//!
//! Alerts are matched against the skymaps of significant GW events in [`matching`].

pub mod consumer;
pub mod matching;
pub mod notices;
pub mod store;

pub use consumer::GcnConsumer;
pub use matching::{ActiveGwLocalizations, GwMatch};
pub use notices::{decode_notice, is_supported_topic, NoticeError};
pub use store::{store_notice, GcnCollections, Stored};

use chrono::{DateTime, Utc};
use mongodb::bson::Document;
use sha2::{Digest, Sha256};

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
    /// IceCube's coincidence search on an LVK superevent.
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
pub struct GcnNotice {
    /// SHA-256 of the payload, so a redelivered notice is stored once.
    pub id: String,
    pub source: Source,
    pub trigger_id: String,
    /// The upstream stage or alert type, e.g. `PRELIMINARY` or `FLT_POS`.
    pub notice_type: String,
    pub topic: String,
    /// `None` only for an LVK retraction, which carries no event.
    pub trigger_time: Option<DateTime<Utc>>,
    /// When the notice was issued, or else when Kafka received it.
    pub notice_time: DateTime<Utc>,
    pub aliases: Vec<String>,
    pub tags: Vec<String>,
    pub localization: Option<Localization>,
    /// The notice's own fields, minus any inline skymap.
    pub properties: Document,
    /// The payload as received, minus any inline skymap.
    pub content: String,
}

impl GcnNotice {
    /// The trigger time to the nearest second, which keys the event as SkyPortal's `dateobs` does.
    pub fn dateobs(&self) -> Option<DateTime<Utc>> {
        let micros = self.trigger_time?.timestamp_micros();
        DateTime::from_timestamp((micros + 500_000).div_euclid(1_000_000), 0)
    }
}

/// The `_id` of the event at `dateobs`, e.g. `2026-11-28T10:00:01`.
pub fn dateobs_id(dateobs: DateTime<Utc>) -> String {
    dateobs.format("%Y-%m-%dT%H:%M:%S").to_string()
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
