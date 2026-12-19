fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let code = match args.first().map(String::as_str) {
        Some("acp" | "acpx") => roger_acp::run(&args[1..]),
        Some("mcp") => roger_mcp::run(args),
        _ => roger_wilco_cli::run(args),
    };
    std::process::exit(code);
}
