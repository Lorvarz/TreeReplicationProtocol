use tree_replication::{
    cli::{Args, ready},
    replica::Counter,
    server::Server,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let Some(args) = Args::parse(false)? else {
        return Ok(());
    };
    let topology = args.topology()?;
    if topology.split_enabled() {
        if args.join.is_some() {
            return Err("dynamic join is unavailable in split mode".into());
        }
        tree_replication::split::run(topology, args.id).await?;
        return Ok(());
    }
    let machine = Box::<Counter>::default();
    if let Some(addr) = args.join {
        let server = Server::joining(topology, args.id.clone(), addr, machine)?;
        let listener = server.bind().await?;
        let bound = listener.local_addr()?;
        server
            .run_joining(listener, move || ready(&args.id, bound))
            .await?;
        return Ok(());
    }
    let server = Server::new(topology, args.id.clone(), machine)?;
    let listener = server.bind().await?;
    ready(&args.id, listener.local_addr()?)?;
    server.run(listener).await?;
    Ok(())
}
