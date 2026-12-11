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
    /// Serve /v1/responses and /v1/chat/completions over HTTP.
    ///
    /// Set MODX_PROXY_TOKEN to a separate API key in the process environment.
    /// Clients send it as an Authorization bearer token unless
    /// --dangerously-disable-client-auth is used.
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
    /// Run the proxy through the Vercel Functions runtime. Does not deploy it.
    ///
    /// Reads the process environment, not .env. MODX_PROXY_TOKEN is required.
    /// For automatic refresh, reads the active session imported by modx redis
    /// from REDIS_URL or KV_URL. For local testing, set VERCEL_DEV_PORT.
    #[cfg(unix)]
    Vercel,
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
            modx::serve(
                std::net::SocketAddr::new(address, port),
                dangerously_disable_client_auth,
            )
            .await
        }
        #[cfg(unix)]
        Command::Vercel => modx::serve_vercel().await,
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
