use crate::{control, daemon, network::seeds::Seed, wallet, Error, Result};
use clap::{parser::ValueSource, Arg, ArgMatches, Command};
use grin_util::ZeroingString;
use std::{
    io::{self, BufRead, IsTerminal, Read, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
};

const MAX_MNEMONIC_INPUT_BYTES: u64 = 4096;

pub(crate) fn command() -> Command {
    Command::new("g2pool")
        .about("P2Pool implementation for Grin")
        .version(crate::VERSION)
        .arg(Arg::new("network").long("network").global(true).value_parser(["mainnet", "testnet"]).default_value("mainnet").help("Grin network to join"))
        .arg(Arg::new("data-dir").long("data-dir").global(true).value_name("DIR").value_parser(clap::value_parser!(PathBuf)).help("Override the default local data directory"))
        .arg(Arg::new("wallet-passphrase-file").long("wallet-passphrase-file").global(true).value_name("PATH").value_parser(clap::value_parser!(PathBuf)).help("Read the wallet seed passphrase from a private file"))
        .arg(Arg::new("pool-file").long("pool-file").value_name("PATH").value_parser(clap::value_parser!(PathBuf)).help("Pool definition file (uses <data-dir>/pool.json if present, otherwise built-in Alpha)"))
        .arg(Arg::new("pool-seed").long("pool-seed").value_name("HOST[:PORT]").value_parser(clap::value_parser!(Seed)).action(clap::ArgAction::Append).help("Add a G2Pool bootstrap address or DNS name for the selected network (repeatable)"))
        .arg(Arg::new("stratum-listen").long("stratum-listen").value_name("IP:PORT").value_parser(clap::value_parser!(SocketAddr)).help("Bind address for the Stratum server (default: 0.0.0.0:3420 mainnet, 0.0.0.0:13420 testnet)"))
        .arg(Arg::new("pool-listen").long("pool-listen").value_name("IP:PORT").value_parser(clap::value_parser!(SocketAddr)).action(clap::ArgAction::Append).help("Bind address for G2Pool P2P (default: 0.0.0.0:3417 mainnet, 0.0.0.0:13417 testnet; repeatable, same port)"))
        .arg(Arg::new("pool-max-inbound").long("pool-max-inbound").value_name("COUNT").value_parser(clap::value_parser!(usize)).help("Maximum inbound G2Pool P2P connections (default: 128)"))
        .arg(Arg::new("pool-database-gib").long("pool-database-gib").value_name("GIB").value_parser(clap::value_parser!(u32).range(1..)).help("G2Pool database budget in GiB (default: 2)"))
        .arg(Arg::new("grin-listen").long("grin-listen").value_name("IP:PORT").value_parser(clap::value_parser!(SocketAddr)).help("Bind address for embedded Grin P2P (default: 0.0.0.0:3418 mainnet, 0.0.0.0:13418 testnet)"))
        .arg(Arg::new("grin-api-listen").long("grin-api-listen").value_name("IP:PORT").value_parser(clap::value_parser!(SocketAddr)).help("Bind address for the embedded Grin Foreign HTTP API (disabled by default; owner API stays secret-protected)"))
        .arg(Arg::new("pool-api-listen").long("pool-api-listen").value_name("IP:PORT").value_parser(clap::value_parser!(SocketAddr)).help("Bind address for the read-only Pool HTTP JSON API (disabled by default)"))
        .arg(Arg::new("no-tui").long("no-tui").action(clap::ArgAction::SetTrue).help("Run without the terminal interface"))
        .subcommand(Command::new("status").about("Show daemon and wallet status"))
        .subcommand(
            Command::new("wallet")
                .about("Manage the G2Pool wallet")
                .subcommand_required(true)
                .subcommand(Command::new("mnemonic").about("Print the wallet's 24-word recovery phrase offline"))
                .subcommand(Command::new("restore").about("Restore a wallet offline from a 24-word recovery phrase"))
                .subcommand(Command::new("withdraw").about("Withdraw GRIN through Slatepack")
                    .long_about("Withdraw GRIN through Slatepack. Copy the offer into your receiving wallet, then paste its reply. Ctrl+C cancels an unsigned offer. Run again to resume an interrupted withdrawal.")),
        )
}
fn base(matches: &ArgMatches) -> PathBuf {
    matches
        .get_one::<PathBuf>("data-dir")
        .cloned()
        .unwrap_or_else(crate::default_data_dir)
}
fn network(matches: &ArgMatches) -> grin_core::global::ChainTypes {
    match matches.get_one::<String>("network").map(String::as_str) {
        Some("testnet") => grin_core::global::ChainTypes::Testnet,
        _ => grin_core::global::ChainTypes::Mainnet,
    }
}
fn data_dir(matches: &ArgMatches) -> PathBuf {
    daemon::network_dir(base(matches), network(matches))
}
fn wallet_passphrase_file(matches: &ArgMatches) -> Option<&Path> {
    matches
        .get_one::<PathBuf>("wallet-passphrase-file")
        .map(PathBuf::as_path)
}
pub(crate) fn config(matches: &ArgMatches) -> crate::Result<daemon::Config> {
    let mut config = daemon::Config::load(
        base(matches),
        network(matches),
        matches.get_one::<PathBuf>("pool-file").cloned(),
        matches.get_one::<SocketAddr>("stratum-listen").copied(),
        matches
            .get_many::<SocketAddr>("pool-listen")
            .map_or_else(Vec::new, |addresses| addresses.copied().collect()),
        matches.get_one::<SocketAddr>("grin-listen").copied(),
    );
    config.grin_api = matches.get_one::<SocketAddr>("grin-api-listen").copied();
    config.pool_api = matches.get_one::<SocketAddr>("pool-api-listen").copied();
    if let Some(&max_inbound) = matches.get_one::<usize>("pool-max-inbound") {
        config.max_inbound = max_inbound;
    }
    config.validate_listeners()?;
    if let Some(seeds) = matches.get_many::<Seed>("pool-seed") {
        config.pool_seeds.extend(seeds.cloned());
    }
    if let Some(gib) = matches.get_one::<u32>("pool-database-gib") {
        config.storage.bytes = u64::from(*gib) << 30;
    }
    config.wallet_passphrase_file = wallet_passphrase_file(matches).map(Path::to_owned);
    Ok(config)
}
fn validate_daemon_options(matches: &ArgMatches) -> Result<()> {
    if matches.subcommand_name().is_some()
        && [
            "stratum-listen",
            "pool-listen",
            "pool-max-inbound",
            "pool-api-listen",
            "pool-seed",
            "pool-database-gib",
            "grin-listen",
            "grin-api-listen",
            "pool-file",
            "no-tui",
        ]
        .iter()
        .any(|arg| matches.value_source(arg) == Some(ValueSource::CommandLine))
    {
        return Err(Error::Invalid(
            "daemon options apply only when starting the daemon",
        ));
    }
    let passphrase_allowed = match matches.subcommand() {
        None => true,
        Some(("wallet", args)) => matches!(args.subcommand_name(), Some("mnemonic" | "restore")),
        _ => false,
    };
    if matches.value_source("wallet-passphrase-file") == Some(ValueSource::CommandLine)
        && !passphrase_allowed
    {
        return Err(Error::Invalid(
            "--wallet-passphrase-file applies only to the daemon, wallet mnemonic, and wallet restore",
        ));
    }
    Ok(())
}

fn read_mnemonic(input: impl BufRead, terminal: bool) -> Result<ZeroingString> {
    let mut input = input.take(MAX_MNEMONIC_INPUT_BYTES + 1);
    let mut phrase = String::new();
    let read = if terminal {
        input.read_line(&mut phrase)
    } else {
        input.read_to_string(&mut phrase)
    };
    let phrase = ZeroingString::from(phrase);
    if read? as u64 > MAX_MNEMONIC_INPUT_BYTES {
        return Err(Error::Capacity("wallet recovery phrase input"));
    }
    Ok(phrase)
}

pub fn run() -> Result<()> {
    let matches = command().get_matches();
    validate_daemon_options(&matches)?;
    match matches.subcommand() {
        Some(("status", _)) => {
            let response = control::call(&data_dir(&matches), control::Command::Status)?;
            println!("{}", serde_json::to_string_pretty(&response)?);
            if let control::ResponseResult::Err { message, .. } = response.result {
                return Err(Error::Message(message));
            }
        }
        Some(("wallet", args)) => run_wallet(&matches, args, &data_dir(&matches))?,
        None => daemon::run(config(&matches)?, !matches.get_flag("no-tui"))?,
        _ => unreachable!(),
    }
    Ok(())
}

fn run_wallet(matches: &ArgMatches, args: &ArgMatches, data: &Path) -> Result<()> {
    match args.subcommand_name() {
        Some("withdraw") => println!("{}", wallet::payments::cli::run(data)?),
        Some("mnemonic") => {
            grin_core::global::set_local_chain_type(network(matches));
            let passphrase = wallet::payments::load_passphrase(wallet_passphrase_file(matches))?;
            let phrase = wallet::payments::wallet_mnemonic(data, passphrase)?;
            writeln!(io::stdout().lock(), "{}", &*phrase)?;
        }
        Some("restore") => {
            grin_core::global::set_local_chain_type(network(matches));
            let passphrase = wallet::payments::load_passphrase(wallet_passphrase_file(matches))?;
            let stdin = io::stdin();
            let terminal = stdin.is_terminal();
            if terminal {
                eprintln!("Enter the 24-word recovery phrase on one line, then press Enter.");
            }
            let phrase = read_mnemonic(stdin.lock(), terminal)?;
            wallet::payments::wallet_restore(data, phrase, passphrase)?;
            println!("Wallet restored.");
        }
        _ => unreachable!(),
    }
    Ok(())
}

#[cfg(test)]
#[path = "cli_tests.rs"]
mod tests;
