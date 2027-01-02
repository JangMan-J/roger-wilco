fn main() {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let mut cmd = 0;
    while matches!(
        args.get(cmd).map(String::as_str),
        Some("--id" | "--as" | "--data-dir" | "--socket")
    ) {
        cmd += 2;
    }
    let code = match args.get(cmd).map(String::as_str) {
        Some("acp" | "acpx") => {
            args.remove(cmd);
            if args.len() > cmd {
                args[..=cmd].rotate_right(1);
            }
            roger_acp::run(&args)
        }
        Some("mcp") => roger_mcp::run(args),
        _ => roger_wilco_cli::run(args),
    };
    std::process::exit(code);
}
