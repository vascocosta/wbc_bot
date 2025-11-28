mod wbc;

use std::sync::Arc;

use anyhow::{Context, Result};
use futures::prelude::*;
use irc::client::prelude::*;
use tokio::{
    spawn,
    sync::{Mutex, mpsc, watch},
};

#[tokio::main]
async fn main() -> Result<()> {
    let config = Config::load("config.toml")?;
    let channel = config
        .options
        .get("channel")
        .context("Failed to get channel from config")?;

    // Create communication channels.
    let (tx, mut rx) = mpsc::unbounded_channel();
    let (shutdown_tx, shutdown_rx) = watch::channel::<bool>(false);

    let client = Arc::new(Mutex::new(Client::new("config.toml").await?));

    println!("before identify");
    client.lock().await.identify()?;
    println!("after identify");

    let mut stream = client.lock().await.stream()?;

    // Spawn a task to handle incoming messages.
    let client_clone = client.clone();
    let reader_handle = spawn(async move {
        let mut shutdown_rx = shutdown_rx.clone();

        tokio::select! {
            _ = async {
                while let Some(message) = stream.next().await.transpose().unwrap() {
                if let Command::PRIVMSG(channel, message) = message.command {
                    println!("<{}> {}", channel, message);
                }
            }} => {},
            _ = shutdown_rx.changed() => {
                client_clone.lock().await.send_quit("QUIT").unwrap();
            }
        }
    });

    // Spawn a task to get the WBC points for each race.
    spawn(async move {
        if let Err(e) = wbc::wbc(tx).await {
            eprintln!("{e}");
        }
    });

    while let Some(message) = rx.recv().await {
        client.lock().await.send_privmsg(channel, message)?;
    }

    shutdown_tx
        .send(true)
        .context("Failed to send shutdown message")?;

    match reader_handle.await {
        Ok(_) => println!("IRC reader task shutdown"),
        Err(e) => eprintln!("Fail: {e}"),
    }

    Ok(())
}
