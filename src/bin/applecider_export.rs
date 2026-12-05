use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Export(ExportArgs),
    CompareCalibrated { input: PathBuf },
}

#[derive(Parser)]
struct ExportArgs {
    #[arg(long)]
    model: String,
    #[arg(long)]
    input: PathBuf,
    #[arg(long)]
    output: PathBuf,
    #[arg(long, default_value_t = 64)]
    batch_size: usize,
    #[arg(long, default_value_t = 80)]
    limit: usize,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    use boom::enrichment::replay_export::{compare_calibrated, export};
    match Args::parse().command {
        Command::Export(args) => export(
            &args.model,
            &args.input,
            &args.output,
            args.batch_size,
            args.limit,
        ),
        Command::CompareCalibrated { input } => compare_calibrated(&input),
    }
}
