use std::process::ExitCode;

use molt_server::{Config, HELP, ParseOutcome, VERSION, run};

fn main() -> ExitCode {
    let outcome = match Config::from_env_and_args() {
        Ok(outcome) => outcome,
        Err(error) => {
            eprintln!("molt: {error}");
            return ExitCode::FAILURE;
        }
    };

    let config = match outcome {
        ParseOutcome::Help => {
            print!("{HELP}");
            return ExitCode::SUCCESS;
        }
        ParseOutcome::Version => {
            println!("molt {VERSION}");
            return ExitCode::SUCCESS;
        }
        ParseOutcome::Run(config) => config,
    };

    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    if let Some(threads) = config.worker_threads {
        builder.worker_threads(threads);
    }
    let runtime = match builder.build() {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("molt: {error}");
            return ExitCode::FAILURE;
        }
    };

    match runtime.block_on(run(config)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("molt: {error}");
            ExitCode::FAILURE
        }
    }
}
