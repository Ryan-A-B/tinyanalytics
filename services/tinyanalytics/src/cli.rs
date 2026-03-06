use clap::{Parser, Subcommand};
use dialoguer::{theme::ColorfulTheme, Input, Select};

use crate::app::{load_auth_config_from_env, run_from_env};
use crate::auth::{create_token, decode_token, parse_access_scope};
use crate::storage::now_utc_millis;

#[derive(Parser)]
#[command(name = "tinyanalytics")]
#[command(about = "Tiny analytics service", long_about = None)]
struct CommandLine {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Serve,
    Tui,
}

pub async fn run_from_cli() -> Result<(), String> {
    let command_line = CommandLine::parse();
    match command_line.command {
        Command::Serve => {
            run_from_env().await;
            Ok(())
        }
        Command::Tui => run_tui(),
    }
}

fn run_tui() -> Result<(), String> {
    let auth_config = load_auth_config_from_env();
    let theme = ColorfulTheme::default();

    loop {
        let menu_options = vec![
            "Create write token",
            "Create read token",
            "Check token",
            "Exit",
        ];

        let selection = Select::with_theme(&theme)
            .with_prompt("tinyanalytics TUI")
            .items(&menu_options)
            .default(0)
            .interact()
            .map_err(|error| format!("failed reading selection: {error}"))?;

        match selection {
            0 => {
                create_token_flow(&auth_config, "write")?;
            }
            1 => {
                create_token_flow(&auth_config, "read")?;
            }
            2 => {
                check_token_flow(&auth_config)?;
            }
            _ => break,
        }
    }

    Ok(())
}

fn create_token_flow(auth_config: &crate::auth::AuthConfig, access: &str) -> Result<(), String> {
    let subject: String = Input::new()
        .with_prompt("Token subject (optional, press enter to skip)")
        .allow_empty(true)
        .interact_text()
        .map_err(|error| format!("failed reading token subject: {error}"))?;

    let access_scope = parse_access_scope(access)?;
    let issued_at_unix_seconds = (now_utc_millis() / 1000).max(0) as u64;
    let token = create_token(
        auth_config,
        access_scope,
        if subject.is_empty() { None } else { Some(subject) },
        issued_at_unix_seconds,
    )?;

    println!();
    println!("Token created ({access}):");
    println!("{token}");
    println!();

    Ok(())
}

fn check_token_flow(auth_config: &crate::auth::AuthConfig) -> Result<(), String> {
    let token: String = Input::new()
        .with_prompt("Paste token")
        .interact_text()
        .map_err(|error| format!("failed reading token: {error}"))?;

    match decode_token(auth_config, &token) {
        Ok(claims) => {
            println!();
            println!("Token is valid");
            println!("access: {}", claims.access);
            println!("subject: {}", claims.subject.unwrap_or_else(|| "<none>".to_string()));
            println!("iat: {}", claims.iat);
            println!();
        }
        Err(error_message) => {
            println!();
            println!("Token invalid: {error_message}");
            println!();
        }
    }

    Ok(())
}
