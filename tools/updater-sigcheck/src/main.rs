#![forbid(unsafe_code)]

use std::path::PathBuf;

use clap::Parser;
use nt_updater_sigcheck::verify_directory;

#[derive(Parser)]
#[command(about = "Verify staged Tauri updater signatures before publishing")]
struct Args {
    /// Tauri configuration with the updater public key.
    #[arg(long)]
    config: PathBuf,
    /// Expected signed app version.
    #[arg(long, value_parser = clap::builder::NonEmptyStringValueParser::new())]
    version: String,
    /// Directory containing the staged payloads and signature sidecars.
    directory: PathBuf,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let verified = verify_directory(&args.config, &args.version, &args.directory)?;
    println!(
        "Verified {verified} updater signatures for {}",
        args.version
    );
    Ok(())
}
