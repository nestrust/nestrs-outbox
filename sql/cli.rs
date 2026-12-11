use nest_outbox::outbox_schemas::SCHEMAS;
use nest_store_kit::cli::run_store_cli;
use std::{env, process::ExitCode};

#[tokio::main]
async fn main() -> ExitCode {
    let url = env::var("DATABASE_URL").ok();
    match run_store_cli("nest-outbox", SCHEMAS, env::args().skip(1), url.as_deref()).await {
        Ok(output) => {
            print!("{}", output.text);
            ExitCode::from(output.code)
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
