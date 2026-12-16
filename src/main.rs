use std::process::ExitCode;

const USAGE: &str = "usage: smiddy [command]

  (none)    open the conversation, starting the daemon if needed
  status    show whether the daemon is running
  stop      stop the daemon after running replies finish
  cancel    cancel every running reply (also while the daemon is stopping)
  replay    replay a recorded turn offline (see `smiddy replay --help`)
  daemon    run the daemon in the foreground (normally started for you)
  version   print the build

Data lives in SMIDDY_HOME (default ~/.smiddy).";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    // Control commands take no arguments; anything extra (`--help`, a
    // session id) is refused before anything is sent to the daemon.
    if let Some(cmd @ ("status" | "stop" | "cancel")) = args.first().map(String::as_str) {
        if args.len() > 1 {
            eprintln!(
                "smiddy: `{cmd}` takes no arguments (got {:?})\n\n{USAGE}",
                &args[1..]
            );
            return ExitCode::from(2);
        }
    }
    let result = match args.first().map(String::as_str) {
        None => smiddy::client::run().map(|_| 0),
        Some("daemon") => smiddy::daemon::run(),
        Some("status") => control(Control::Status),
        Some("stop") => control(Control::Stop),
        Some("cancel") => control(Control::Cancel),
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

#[derive(PartialEq)]
enum Control {
    Status,
    Stop,
    Cancel,
}

fn control(what: Control) -> Result<i32, String> {
    let stop = what == Control::Stop;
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
                return Ok(if what == Control::Status { 3 } else { 0 });
            }
            Err(ConnectError::Fatal(m)) => return Err(m),
        };
        // Control requests are answered at once; a daemon that greets but
        // then stays silent is reported, not waited on.
        let ask = |req| async {
            match tokio::time::timeout(std::time::Duration::from_secs(5), conn.request(req)).await {
                Ok(r) => r,
                Err(_) => Err(format!(
                    "the daemon (pid {}) did not answer; check it with `ps`",
                    conn.daemon_pid
                )),
            }
        };
        if what == Control::Cancel {
            return match ask(Request::Cancel {
                session: None,
                turn: None,
                attempt: None,
            }).await? {
                Response::Cancelled { cancelled } => {
                    for r in &cancelled {
                        println!(
                            "cancelled: session {} turn {} attempt {}",
                            r.session, r.turn, r.attempt
                        );
                    }
                    Ok(0)
                }
                Response::Error { code, .. } if code == "idle" => {
                    println!("nothing is running");
                    Ok(0)
                }
                Response::Error { message, .. } => Err(message),
                other => Err(format!("unexpected reply {other:?}")),
            };
        }
        if stop {
            return match ask(Request::Stop).await? {
                Response::Stopping { running } if running.is_empty() => {
                    println!("daemon: stopping (pid {})", conn.daemon_pid);
                    Ok(0)
                }
                Response::Stopping { running } => {
                    println!(
                        "daemon: stopping after {} running repl{} finish{} (pid {}); nothing new is admitted",
                        running.len(),
                        if running.len() == 1 { "y" } else { "ies" },
                        if running.len() == 1 { "es" } else { "" },
                        conn.daemon_pid
                    );
                    for r in &running {
                        println!("  session {} turn {} attempt {}", r.session, r.turn, r.attempt);
                    }
                    println!("to stop sooner, cancel them with `smiddy cancel`");
                    Ok(0)
                }
                other => Err(format!("unexpected reply {other:?}")),
            };
        }
        match ask(Request::Status).await? {
            Response::Status {
                pid,
                build,
                protocol,
                high_water,
                running,
                stopping,
            } => {
                let state = if stopping { "stopping (draining)" } else { "running" };
                println!("daemon: {state}, pid {pid}, build {build}, protocol {protocol}");
                println!("events: {high_water}");
                println!("running replies: {}", running.len());
                for r in &running {
                    println!("  session {} turn {} attempt {}", r.session, r.turn, r.attempt);
                }
                Ok(0)
            }
            other => Err(format!("unexpected reply {other:?}")),
        }
    })
}
