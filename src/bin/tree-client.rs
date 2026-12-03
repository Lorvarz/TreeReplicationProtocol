use std::io::{self, BufRead};
use tree_replication::{
    cli::{Args, error, ready},
    client::{Command, Session},
    emit,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let Some(args) = Args::parse(true)? else {
        return Ok(());
    };
    let mut session = Session::connect(args.topology()?, &args).await?;
    ready(&args.id, session.callback())?;
    for line in io::stdin().lock().lines() {
        let line = line?;
        let result = match serde_json::from_str::<Command>(&line) {
            Ok(command) => session.execute(command).await,
            Err(err) => error("invalid_command", &err.to_string()),
        };
        emit(&result)?;
    }
    Ok(())
}
