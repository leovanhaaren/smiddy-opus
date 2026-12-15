use std::process::ExitCode;

const USAGE: &str = "usage: smiddy [command]

  (none)    open the conversation, starting the daemon if needed
  status    show whether the daemon is running
  stop      stop the daemon after running replies finish
  replay    replay a recorded turn offline (see `smiddy replay --help`)
  daemon    run the daemon in the foreground (normally started for you)
  version   print the build

Data lives in SMIDDY_HOME (default ~/.smiddy).";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        None => smiddy::client::run().map(|_| 0),
        Some("daemon") => smiddy::daemon::run(),
        Some("status") => status(false),
        Some("stop") => status(true),
        Some("replay") => smiddy::replay::main(&args[1..]),
        Some("version" | "--version" | "-V") => {
            println!(
                "smiddy {} (protocol {})",
                smiddy::ids::BUILD,
                smiddy::protocol::PROTOCOL
            );
            Ok(0)
        }
        Some("dev") if args.get(1).map(String::as_str) == Some("fixture-provider") => {
            smiddy::dev::run_fixture_provider(&args[2..]).map(|_| 0)
        }
        Some("help" | "--help" | "-h") => {
            println!("{USAGE}");
            Ok(0)
        }
        Some(other) => Err(format!("unknown command {other}\n\n{USAGE}")),
    };
    match result {
        Ok(code) => ExitCode::from(code as u8),
        Err(e) => {
            eprintln!("smiddy: {e}");
            ExitCode::from(1)
        }
    }
}

fn status(stop: bool) -> Result<i32, String> {
    use smiddy::client::conn::{Conn, ConnectError};
    use smiddy::protocol::{Request, Response};
    let paths = smiddy::paths::Paths::resolve()?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    rt.block_on(async {
        let conn = match Conn::connect(&paths).await {
            Ok(c) => c,
            Err(ConnectError::Unreachable(_)) => {
                println!("daemon: not running");
                return Ok(if stop { 0 } else { 3 });
            }
            Err(ConnectError::Fatal(m)) => return Err(m),
        };
        if stop {
            conn.request(Request::Stop).await?;
            println!("daemon: stopping after running replies finish");
            return Ok(0);
        }
        match conn.request(Request::Status).await? {
            Response::Status {
                pid,
                build,
                protocol,
                high_water,
                running,
            } => {
                println!("daemon: running, pid {pid}, build {build}, protocol {protocol}");
                println!("events: {high_water}");
                println!("running replies: {}", running.len());
                Ok(0)
            }
            other => Err(format!("unexpected reply {other:?}")),
        }
    })
}
