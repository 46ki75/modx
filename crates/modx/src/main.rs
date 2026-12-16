//! Command-line entry point for sign-in and the inference proxy.

use std::process::ExitCode;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(about = "Sign in with ChatGPT and serve streaming Responses", version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Open browser sign-in and print credential JSON to stdout.
    ///
    /// Set MODX_HOST_ID in the process environment to this host's stable
    /// UUIDv4, with or without the urn:uuid: prefix. No app state is written.
    Login,
    /// Import credentials and select the active OAuth registration in Redis.
    ///
    /// Pipe JSON from modx login: modx login | modx redis. The command reads the
    /// Redis URL from REDIS_URL (or KV_URL as a fallback) in the process environment.
    /// Existing refresh tokens are not overwritten. Restart servers to use a new selection.
    #[cfg(unix)]
    Redis,
    /// Serve /v1/responses, /v1/chat/completions, and /v1/messages over HTTP.
    ///
    /// Invocation logs include the source IP, endpoint, model, and reasoning effort.
    /// Set RUST_LOG=modx=warn to suppress them.
    ///
    /// Set MODX_PROXY_TOKEN to a separate API key in the process environment.
    /// Clients send it as an Authorization bearer token or, for /v1/messages,
    /// in x-api-key, unless --dangerously-disable-client-auth is used.
    ///
    /// For automatic refresh, set REDIS_URL and import a session with
    /// modx login | modx redis. The rotating refresh token is saved in Redis;
    /// access tokens stay in memory. Set MODX_ACCESS_TOKEN to use manual mode instead.
    #[cfg(unix)]
    Serve {
        /// IP address to bind.
        #[arg(long, value_name = "IP", default_value = "127.0.0.1")]
        address: std::net::IpAddr,
        /// TCP port. Use 0 to let the OS choose a free port.
        #[arg(long, default_value_t = 8080)]
        port: u16,
        /// Allow requests without a proxy API key. Only permitted on loopback addresses.
        #[arg(long)]
        dangerously_disable_client_auth: bool,
    },
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let result = match Cli::parse().command {
        Command::Login => modx::login().await,
        #[cfg(unix)]
        Command::Redis => modx::seed_redis().await,
        #[cfg(unix)]
        Command::Serve {
            address,
            port,
            dangerously_disable_client_auth,
        } => {
            tracing_subscriber::fmt()
                .with_env_filter(
                    tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| "modx=info".into()),
                )
                .with_writer(std::io::stderr)
                .init();
            modx::serve(
                std::net::SocketAddr::new(address, port),
                dangerously_disable_client_auth,
            )
            .await
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            // OAuth and storage errors can contain credentials. Print only the context.
            eprintln!("modx: {error}");
            ExitCode::FAILURE
        }
    }
}
