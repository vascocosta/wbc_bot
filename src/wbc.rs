use std::time::Duration;

use anyhow::{Context, Result};
use tokio::{fs::read_to_string, sync::mpsc::UnboundedSender, time::sleep};

const ALL_RESULTS: &str = "all_results.csv";
const CURRENT_RESULTS: &str = "results.csv";

pub async fn wbc(tx: UnboundedSender<String>) -> Result<()> {
    let all_results = read_to_string(ALL_RESULTS)
        .await
        .context("Failed to open results file")?;
    let lines: Vec<&str> = all_results.lines().collect();

    sleep(Duration::from_secs(20)).await;

    for line in 0..lines.len() {
        tx.send(lines[line].to_string())?;
        tx.send("!wbc".to_string())?;

        sleep(Duration::from_secs(20)).await;

        let current_lines: Vec<&str> = lines.iter().map(|line| *line).take(line + 1).collect();
        tokio::fs::write(CURRENT_RESULTS, current_lines.join("\n"))
            .await
            .context("Failed to write results file")?;
    }

    Ok(())
}
