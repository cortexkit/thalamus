#![forbid(unsafe_code)]

use thalamus_harness_module::{
    cli::{parse, Command},
    wire, Error,
};

fn main() -> Result<(), Error> {
    // Parse the entire argument list before even creating the runtime: an unknown
    // flag must not consume the inherited nonce or touch the daemon's files.
    match parse(std::env::args_os().skip(1))? {
        Command::Version => println!("{}", thalamus_harness_module::cli::version()),
        Command::MigrationChains => {
            println!("{}", thalamus_harness_module::cli::migration_chains())
        }
        Command::Help => println!(
            "ck-thalamus-harness --subc <connection-file> | --version | --migration-chains"
        ),
        Command::Run(path) => {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?
                .block_on(wire::run(path))?;
        }
    }
    Ok(())
}
