use crate::{
    kafka::base::{AlertConsumer, AlertProducer},
    utils::{data::count_files_in_dir, enums::Survey},
};
use tracing::info;

const SPECTRA_DEFAULT_NB_PARTITIONS: usize = 3;

/// One long-lived topic per spectroscopic survey: spectra are not partitioned by night.
pub fn spectra_topic(survey: &Survey) -> String {
    format!("{}_spectra", survey.as_str().to_lowercase())
}

#[derive(Clone)]
pub struct SpectraAlertConsumer {
    survey: Survey,
    output_queue: String,
}

impl SpectraAlertConsumer {
    pub fn new(survey: Survey, output_queue: Option<&str>) -> Self {
        let output_queue = output_queue
            .map(str::to_string)
            .unwrap_or_else(|| survey.alert_input_queue());
        SpectraAlertConsumer {
            survey,
            output_queue,
        }
    }
}

#[async_trait::async_trait]
impl AlertConsumer for SpectraAlertConsumer {
    fn topic_names(&self, _timestamp: i64) -> Vec<String> {
        vec![spectra_topic(&self.survey)]
    }
    fn subscription_topics(&self, _timestamp: i64, _window_days: u64) -> Vec<String> {
        vec![spectra_topic(&self.survey)]
    }
    fn output_queue(&self) -> String {
        self.output_queue.clone()
    }
    fn survey(&self) -> &'static str {
        self.survey.as_str()
    }
}

/// Replays spectrum events from local Avro files; the boompy producers publish live.
pub struct SpectraAlertProducer {
    survey: Survey,
    limit: i64,
    server_url: String,
    verbose: bool,
}

impl SpectraAlertProducer {
    pub fn new(survey: Survey, limit: i64, server_url: &str, verbose: bool) -> Self {
        SpectraAlertProducer {
            survey,
            limit,
            server_url: server_url.to_string(),
            verbose,
        }
    }
}

#[async_trait::async_trait]
impl AlertProducer for SpectraAlertProducer {
    fn topic_name(&self) -> String {
        spectra_topic(&self.survey)
    }
    fn data_directory(&self) -> String {
        format!(
            "data/alerts/{}/spectra",
            self.survey.as_str().to_lowercase()
        )
    }
    fn server_url(&self) -> String {
        self.server_url.clone()
    }
    fn limit(&self) -> i64 {
        self.limit
    }
    fn verbose(&self) -> bool {
        self.verbose
    }
    fn default_nb_partitions(&self) -> usize {
        SPECTRA_DEFAULT_NB_PARTITIONS
    }
    async fn download_alerts_from_archive(&self) -> Result<i64, Box<dyn std::error::Error>> {
        let data_folder = self.data_directory();
        info!(
            "Checking for {} spectra in folder {}",
            self.survey, data_folder
        );
        std::fs::create_dir_all(&data_folder)?;
        let count = count_files_in_dir(&data_folder, Some(&["avro"]))?;
        if count < 1 {
            return Err(format!(
                "no {} spectra in {}; write them with the boompy spectra producers",
                self.survey, data_folder
            )
            .into());
        }
        Ok(count as i64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_spectroscopic_survey_has_its_own_topic() {
        let topics: Vec<String> = [
            Survey::Fritz,
            Survey::Desi,
            Survey::Sdss,
            Survey::Lamost,
            Survey::Fourmost,
        ]
        .iter()
        .map(spectra_topic)
        .collect();
        assert_eq!(
            topics,
            [
                "fritz_spectra",
                "desi_spectra",
                "sdss_spectra",
                "lamost_spectra",
                "fourmost_spectra"
            ]
        );
    }
}
