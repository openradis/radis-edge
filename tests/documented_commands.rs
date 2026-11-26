//! Every `radis-edge` command line printed in the documentation must
//! actually parse and validate.
//!
//! This exists because the repository README's first-run command stopped
//! working and nobody noticed: `--invalidate-origin` became required
//! whenever `--auth-token` is set, and the quickstart still showed the
//! two-flag form. It failed at startup with a config error, which is the
//! worst possible first impression — the reader concludes the project does
//! not run, not that one flag moved.
//!
//! `docs/COVERAGE.md` was worse: it used `--port`, an option that does not
//! exist under any spelling.
//!
//! The gate is deliberately *not* "spawn the process and see". It drives
//! the same two functions the binary does — `Cli::try_parse_from` then
//! `Config::from_cli` — so it catches an unknown flag, a missing required
//! flag, and a rejected combination, in milliseconds and with no ports.
//! Documentation is an API; this is its type check.

use clap::Parser;
use radis_edge::config::{Cli, Config};

/// Markdown that may contain runnable `radis-edge` invocations, relative
/// to the repository root.
const DOCUMENTED: &[&str] = &["README.md", "DEPLOYMENT.md"];

fn repository_root() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// Split one command line into arguments, honoring quotes and dropping a
/// trailing shell comment or background `&`.
fn split_arguments(line: &str) -> Vec<String> {
    let mut arguments = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;

    for character in line.chars() {
        match (quote, character) {
            (Some(open), c) if c == open => quote = None,
            (Some(_), c) => current.push(c),
            (None, c @ ('"' | '\'')) => quote = Some(c),
            (None, '#') => break,
            (None, c) if c.is_whitespace() => {
                if !current.is_empty() {
                    arguments.push(std::mem::take(&mut current));
                }
            }
            (None, c) => current.push(c),
        }
    }
    if !current.is_empty() {
        arguments.push(current);
    }
    while arguments.last().is_some_and(|last| last == "&") {
        arguments.pop();
    }
    arguments
}

/// Every documented invocation, as (file, line, arguments-after-the-binary).
///
/// Only fenced shell blocks are considered. Prose mentions a command shape
/// in passing (`cargo run -p radis-edge -- …`), and treating those as
/// runnable would make this gate cry wolf until somebody deleted it.
fn documented_invocations(source: &str) -> Vec<(usize, Vec<String>)> {
    // Join backslash continuations so a multi-line block is one command.
    let mut joined: Vec<(usize, String)> = Vec::new();
    let mut pending: Option<(usize, String)> = None;
    let mut inside_shell_block = false;
    for (index, raw) in source.lines().enumerate() {
        let trimmed_fence = raw.trim();
        if let Some(info) = trimmed_fence.strip_prefix("```") {
            if inside_shell_block {
                inside_shell_block = false;
            } else {
                inside_shell_block = matches!(info.trim(), "console" | "sh" | "bash" | "shell");
            }
            pending = None;
            continue;
        }
        if !inside_shell_block {
            continue;
        }
        let line = raw.trim_start_matches("$ ").trim();
        let (body, continues) = match line.strip_suffix('\\') {
            Some(head) => (head.trim_end(), true),
            None => (line, false),
        };
        match pending.as_mut() {
            Some((_, accumulated)) => {
                accumulated.push(' ');
                accumulated.push_str(body);
            }
            None => pending = Some((index + 1, body.to_string())),
        }
        if !continues {
            let (start, text) = pending.take().expect("pending was just set");
            joined.push((start, text));
        }
    }

    let mut found = Vec::new();
    for (line, text) in joined {
        // `cargo run … -p radis-edge -- <args>` or a bare `radis-edge <args>`.
        // The trailing space matters: without it this also matches
        // `cargo clippy -p radis-edge --all-targets`, and the gate starts
        // reporting `-D warnings` as an unknown radis-edge flag.
        let rest = if let Some(position) = text.find("-p radis-edge -- ") {
            &text[position + "-p radis-edge -- ".len()..]
        } else if let Some(stripped) = text.strip_prefix("radis-edge ") {
            stripped
        } else {
            continue;
        };
        let arguments = split_arguments(rest);
        if !arguments.is_empty() {
            found.push((line, arguments));
        }
    }
    found
}

/// A documented `"$SHELL_VARIABLE"` stands in for a real value.
fn substitute_shell_variables(arguments: Vec<String>) -> Vec<String> {
    arguments
        .into_iter()
        .map(|argument| {
            if argument.starts_with('$') {
                "documented-placeholder".to_string()
            } else {
                argument
            }
        })
        .collect()
}

#[test]
fn every_documented_radis_edge_command_parses_and_validates() {
    let root = repository_root();
    let mut checked = 0;
    let mut failures = Vec::new();

    for relative in DOCUMENTED {
        let path = root.join(relative);
        let source = match std::fs::read_to_string(&path) {
            Ok(source) => source,
            // A documentation file that has been renamed must not silently
            // drop out of coverage.
            Err(error) => {
                failures.push(format!("{relative}: cannot read ({error})"));
                continue;
            }
        };

        for (line, arguments) in documented_invocations(&source) {
            checked += 1;
            let arguments = substitute_shell_variables(arguments);
            let invocation = std::iter::once("radis-edge".to_string())
                .chain(arguments.iter().cloned())
                .collect::<Vec<_>>();

            match Cli::try_parse_from(&invocation) {
                Err(error) => failures.push(format!(
                    "{relative}:{line}: does not parse: {}\n    {}",
                    error.kind(),
                    arguments.join(" ")
                )),
                Ok(cli) => {
                    if let Err(error) = Config::from_cli(cli) {
                        failures.push(format!(
                            "{relative}:{line}: parses but is rejected at startup: {error}\n    {}",
                            arguments.join(" ")
                        ));
                    }
                }
            }
        }
    }

    assert!(
        checked > 0,
        "found no documented radis-edge invocations at all — the extractor \
         has probably stopped matching the documentation's command shape, \
         which would make this test pass by looking nowhere"
    );
    assert!(
        failures.is_empty(),
        "{} of {checked} documented radis-edge command(s) would not start:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
