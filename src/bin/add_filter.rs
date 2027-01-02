use boom::api::catalogs::{catalog_exists, WATCHLIST_PREFIX};
use boom::conf::{load_dotenv, AppConfig};
use boom::filter::{Filter, FilterVersion, SURVEYS_REQUIRING_PERMISSIONS, VALID_ZTF_PROGRAMIDS};
use boom::utils::enums::Survey;
use clap::Parser;
use std::collections::HashMap;
use tracing::{error, Level};
use tracing_subscriber::FmtSubscriber;

#[derive(Parser)]
struct Cli {
    #[arg(value_enum, help = "Survey to add a filter for.")]
    survey: Survey,
    #[arg(help = "Name of the filter to be added.")]
    name: String,
    #[arg(help = "Path to the JSON file containing the filter")]
    filter_file: String,
    #[arg(
        long,
        help = "Optional description of the filter.",
        default_value = "Added via CLI"
    )]
    description: String,
    #[arg(
        long,
        value_delimiter = ',',
        help = "Comma-separated permission program IDs. Required for surveys with a permission system (e.g. ZTF: 1=public, 2=partnership, 3=Caltech); ignored for others."
    )]
    permissions: Option<Vec<i32>>,
    #[arg(
        long,
        help = "Optional watchlist catalog name to bind the filter to (must start with 'watchlist_')."
    )]
    watchlist: Option<String>,
}

fn now_jd() -> f64 {
    use chrono::Utc;
    (Utc::now().timestamp() as f64) / 86400.0 + 2440587.5
}

#[tokio::main]
async fn main() {
    // Load environment variables from .env file before anything else
    load_dotenv();

    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::INFO)
        .finish();

    tracing::subscriber::set_global_default(subscriber).expect("setting default subscriber failed");

    let args = Cli::parse();
    let name = args.name;
    let description = args.description;
    let survey = args.survey;
    let filter_file = args.filter_file;
    let watchlist = args.watchlist;
    let permissions = if SURVEYS_REQUIRING_PERMISSIONS.contains(&survey) {
        let Some(perms) = args.permissions else {
            eprintln!(
                "--permissions is required for survey {:?} (e.g. --permissions 1 for public-only)",
                survey
            );
            std::process::exit(1);
        };
        let valid: &[i32] = match survey {
            Survey::Ztf | Survey::ZtfSkydiff => &VALID_ZTF_PROGRAMIDS,
            _ => &[],
        };
        let invalid: Vec<i32> = perms
            .iter()
            .copied()
            .filter(|p| !valid.contains(p))
            .collect();
        if !invalid.is_empty() {
            eprintln!(
                "Invalid programid(s) {:?} for survey {:?}; valid values are {:?}",
                invalid, survey, valid
            );
            std::process::exit(1);
        }
        HashMap::from([(survey.clone(), perms)])
    } else if survey == Survey::Fritz {
        // FRITZ filters read only the spectra shared with these Fritz groups.
        let Some(groups) = args.permissions else {
            eprintln!("--permissions is required for survey FRITZ: the Fritz group IDs");
            std::process::exit(1);
        };
        HashMap::from([(Survey::Fritz, groups)])
    } else {
        HashMap::new()
    };

    // read the JSON as a string
    let filter_pipeline = match std::fs::read_to_string(&filter_file) {
        Ok(filter) => filter,
        Err(e) => {
            eprintln!("Error reading filter file: {}", e);
            std::process::exit(1);
        }
    };

    let config = AppConfig::from_default_path().unwrap();
    let db = match config.build_db().await {
        Ok(db) => db,
        Err(e) => {
            error!("error building db: {}", e);
            std::process::exit(1);
        }
    };

    // Validate the watchlist name match an existing collection,
    // so we don't insert a filter that would never match.
    if let Some(ref name) = watchlist {
        if !name.starts_with(WATCHLIST_PREFIX) {
            eprintln!(
                "watchlist catalog name must start with '{}'",
                WATCHLIST_PREFIX
            );
            std::process::exit(1);
        }
        if !catalog_exists(&db, name).await {
            eprintln!(
                "watchlist catalog '{}' does not exist in the database; \
                 import the source list as a Mongo collection first",
                name
            );
            std::process::exit(1);
        }
        // Validate the watchlist is configured for crossmatch on this survey
        let configured = config
            .crossmatch
            .get(&survey)
            .map(|cats| cats.iter().any(|c| c.catalog == *name))
            .unwrap_or(false);
        if !configured {
            eprintln!(
                "watchlist '{}' is not configured for crossmatch on survey {:?}.",
                name, survey
            );
            std::process::exit(1);
        }
    }

    // Create a bson document with id, active, catalog, permissions
    // group_id, and a fv array with one doc that has a fid field and a pipeline field
    let filter_id: String = uuid::Uuid::new_v4().to_string();

    let filter = Filter {
        id: filter_id.clone(),
        name,
        description: Some(description),
        active: true,
        user_id: "cli".to_string(),
        watchlist,
        survey,
        permissions,
        fv: vec![FilterVersion {
            fid: "v2e0fs".to_string(),
            pipeline: filter_pipeline,
            created_at: now_jd(),
            changelog: Some("Initial version added via CLI".to_string()),
        }],
        active_fid: "v2e0fs".to_string(),
        created_at: now_jd(),
        updated_at: now_jd(),
    };

    // insert the filter into the database
    let collection = db.collection::<Filter>("filters");

    match collection.insert_one(filter).await {
        Ok(_) => {
            println!(
                "Filter with ID {} added successfully from {}",
                filter_id, filter_file
            );
        }
        Err(e) => {
            error!("error inserting filter obj: {}", e);
        }
    }
}
