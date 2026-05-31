//! `elephant run` — 执行 YAML 流水线。

use std::process;

use elephant_common::CliRunArgs;
use elephant_session::run_pipeline;

use crate::cli::RunArgs;

pub fn run(args: RunArgs) {
    let cli_args = CliRunArgs {
        dry_run: args.dry_run,
        assume_yes: args.yes,
        log_level: args.log_level,
        log_file: args.log_file,
        resume: args.resume,
        no_progress: args.no_progress,
        shard_concurrency: None,
        read_threads: args.read_threads,
        write_threads: args.write_threads,
        workspace: Some(args.workspace.display().to_string()),
    };

    if let Err(e) = run_pipeline(&args.yaml_file, &cli_args) {
        eprintln!("✗ {e}");
        process::exit(1);
    }
}
