fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let code = if args.first().map(String::as_str) == Some("mcp") {
        roger_mcp::run(args)
    } else {
        roger_wilco_cli::run(args)
    };
    std::process::exit(code);
}
