use clap::Parser;

#[tokio::main]
async fn main() {
    let cli = alakir::cli::Cli::parse();
    if let Err(e) = alakir::cli::run(cli).await {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}
