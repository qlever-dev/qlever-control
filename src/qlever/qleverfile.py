from __future__ import annotations

import re
import socket
import subprocess
from argparse import ArgumentTypeError
from configparser import ConfigParser, ExtendedInterpolation, RawConfigParser
from pathlib import Path

from qlever.containerize import Containerize
from qlever.log import log
from qlever.util import parse_timeout, positive_int


def bool_type(val: str) -> bool:
    if val in ["True", "true", "1", "on", "yes"]:
        return True
    elif val in ["False", "false", "0", "off", "no"]:
        return False
    else:
        raise ArgumentTypeError(
            f'"{val}" is not a valid boolean value. Use True/False, true/false, yes/no, 1/0 or on/off.'
        )


class QleverfileException(Exception):
    pass


class Qleverfile:
    """
    Class that defines all the possible parameters that can be specified in a
    Qleverfile + functions for parsing.
    """

    # Runtime parameters (for `settings` and `start` commands).
    SERVER_RUNTIME_PARAMETERS = [
        "cache-load-results",
        "cache-max-num-entries",
        "cache-max-size",
        "cache-max-size-lazy-result",
        "cache-max-size-single-entry",
        "cache-service-results",
        "construct-deduplication",
        "default-query-timeout",
        "disable-caching",
        "division-by-zero-is-undef",
        "enable-distributive-union",
        "enable-materialized-view-query-rewrite",
        "enable-prefilter-on-index-scans",
        "geo-prefilter-planning-max-cost",
        "geo-prefilter-planning-max-rows",
        "group-by-disable-index-scan-optimizations",
        "group-by-hash-map-enabled",
        "lazy-index-scan-max-size-materialization",
        "lazy-index-scan-num-blocks-in-flight",
        "log-level",
        "materialized-view-pattern-match-num-assignments",
        "materialized-view-pattern-match-num-replacement-plans",
        "materialized-view-writer-memory",
        "max-num-threads-per-query",
        "memory-for-queries",
        "pattern-trick-num-tasks-in-flight",
        "permutation-writer-num-blocks-in-flight",
        "prefiltered-optional-join",
        "query-planning-budget",
        "rebuild-index-max-num-threads",
        "rebuild-max-concurrent-permutation-pairs",
        "request-body-limit",
        "service-allowed-iri-prefixes",
        "service-max-redirects",
        "service-max-value-rows",
        "small-index-scan-size-estimate-divisor",
        "sort-in-memory-threshold",
        "sort-num-tasks-in-flight",
        "sparql-results-json-with-meta",
        "spatial-join-max-num-threads",
        "spatial-join-prefilter-max-size",
        "spatial-join-tmp-dir",
        "strip-columns",
        "syntax-test-mode",
        "throw-on-invalid-wkt",
        "throw-on-unbound-variables",
        "treat-default-graph-as-named-graph",
        "use-binsearch-transitive-path",
        "vacuum-minimum-block-size",
        "websocket-update-interval",
        "websocket-updates-enabled",
        "zero-cost-estimate-for-cached-subtree",
    ]

    @staticmethod
    def all_arguments(main_command_name: str) -> dict:
        """
        Define all possible parameters. A value of `None` means that there is
        no default value.
        """

        # Helper function that takes a list of positional arguments and a list
        # of keyword arguments and returns a tuple of both. That way, we can
        # defined arguments below with exactly the same syntax as we would for
        # `argparse.add_argument`.
        def arg(*args, **kwargs):
            return (args, kwargs)

        all_args = {}
        data_args = all_args["data"] = {}
        index_args = all_args["index"] = {}
        server_args = all_args["server"] = {}
        runtime_args = all_args["runtime"] = {}
        ui_args = all_args["ui"] = {}

        data_args["name"] = arg(
            "--name", type=str, required=True, help="The name of the dataset"
        )
        data_args["get_data_cmd"] = arg(
            "--get-data-cmd",
            type=str,
            required=True,
            help="The command to get the data",
        )
        data_args["description"] = arg(
            "--description",
            type=str,
            required=True,
            help="A concise description of the dataset",
        )
        data_args["text_description"] = arg(
            "--text-description",
            type=str,
            default=None,
            help="A concise description of the additional text data if any",
        )
        data_args["format"] = arg(
            "--format",
            type=str,
            default="ttl",
            choices=["ttl", "nt", "nq"],
            help="The format of the data",
        )

        index_args["input_files"] = arg(
            "--input-files",
            type=str,
            required=True,
            help="A space-separated list of patterns that match "
            "all the files of the dataset",
        )
        index_args["cat_input_files"] = arg(
            "--cat-input-files",
            type=str,
            help="The command that produces the input",
        )
        index_args["multi_input_json"] = arg(
            "--multi-input-json",
            type=str,
            default=None,
            help="JSON to specify multiple input files, each with a "
            "`cmd` (command that writes the triples to stdout), "
            "`format` (format like for the `--format` option), "
            "`graph` (name of the graph, use `-` for the default graph), "
            "`parallel` (parallel parsing for large files, where all "
            "prefix declaration are at the beginning)",
        )
        index_args["parallel_parsing"] = arg(
            "--parallel-parsing",
            type=str,
            choices=["true", "false"],
            help="Use parallel parsing (recommended for large files, "
            "but it requires that all prefix declarations are at the "
            "beginning of the file)",
        )
        index_args["settings_json"] = arg(
            "--settings-json",
            type=str,
            default="{}",
            help="The `.settings.json` file for the index",
        )
        index_args["materialized_views"] = arg(
            "--materialized-views",
            type=str,
            default=None,
            help="JSON to specify materialized views to be created at the "
            'end of the index build, of the form `{ "view_name": '
            '"SPARQL query", ... }`; default: do not create any '
            "materialized views",
        )
        index_args["ulimit"] = arg(
            "--ulimit",
            type=int,
            default=None,
            help="Explicitly set the limit for the maximal number of open "
            "files (default: 1048576 when the total size of the input files "
            "is larger than 10 GB)",
        )
        index_args["vocabulary_type"] = arg(
            "--vocabulary-type",
            type=str,
            choices=[
                "on-disk-compressed",
                "on-disk-uncompressed",
                "in-memory-compressed",
                "in-memory-uncompressed",
                "on-disk-compressed-geo-split",
            ],
            default="on-disk-compressed",
            help="The type of the vocabulary to use for the index "
            " (default: `on-disk-compressed`)",
        )
        index_args["index_binary"] = arg(
            "--index-binary",
            type=str,
            default="qlever-index",
            help="The binary for building the index (this requires "
            "that you have compiled QLever on your machine)",
        )
        index_args["stxxl_memory"] = arg(
            "--stxxl-memory",
            type=str,
            help="The amount of memory to use for the index build "
            "(the name of the option has historical reasons)",
        )
        index_args["parser_buffer_size"] = arg(
            "--parser-buffer-size",
            type=str,
            help="Each parser thread reads the input in batches of this size, "
            "and in parallel parsing, each batch that is not the last must be "
            "large enough to contain the end of at least one statement "
            "(default: 10M)",
        )
        index_args["index_rows_per_block"] = arg(
            "--index-rows-per-block",
            type=int,
            help="The number of rows of one block of the permutations (and "
            "of the other sorted lists of the index, like materialized "
            "views); smaller blocks make selective index scans read fewer "
            "rows, at the price of more block metadata (which is held in "
            "RAM) and a slightly larger index (default: 31250, which is "
            "250 kB per column)",
        )
        index_args["geo_cell_grid_level"] = arg(
            "--geo-cell-grid-level",
            type=int,
            default=None,
            help="Level L of the geo cell grid for WKT literals: the grid "
            "cell of each literal is encoded into its ID, which enables the "
            "geo cell prefilter for spatial joins; requires VOCABULARY_TYPE "
            "on-disk-compressed-geo-split (default: no grid)",
        )
        index_args["geo_cell_grid_scheme"] = arg(
            "--geo-cell-grid-scheme",
            type=str,
            choices=[
                "flat",
                "flat-4-shifts",
                "hierarchical",
                "hierarchical-3-shifts",
            ],
            default=None,
            help="Cell assignment scheme of the geo cell grid "
            "(default: flat); only relevant with GEO_CELL_GRID_LEVEL > 0",
        )
        index_args["geo_point_encoding"] = arg(
            "--geo-point-encoding",
            type=str,
            choices=["z-order", "lat-major"],
            default=None,
            help="How geo points are encoded in the IDs of the index; "
            "`lat-major` is how they were encoded before 2026-09-26, it is "
            "deprecated and only meant for software that decodes the IDs of "
            "an index (default: `z-order`)",
        )
        index_args["parsed_geometries_min_length"] = arg(
            "--parsed-geometries-min-length",
            type=int,
            default=None,
            help="Store the WKT literals with at least this many bytes in "
            "the form that libspatialjoin needs, so that spatial joins do "
            "not have to parse them at query time (which takes seconds "
            "for a huge geometry like a country boundary); requires "
            "VOCABULARY_TYPE on-disk-compressed-geo-split, a value like "
            "100000 covers the geometries that matter (default: none)",
        )
        index_args["encode_as_id"] = arg(
            "--encode-as-id",
            type=str,
            help="Space-separated list of IRI prefixes (without angle "
            "brackets); IRIs that start with one of these prefixes, followed "
            "by a sequence of digits, do not require a vocabulary entry but "
            "are directly encoded in the ID (default: none)",
        )
        index_args["only_pso_and_pos_permutations"] = arg(
            "--only-pso-and-pos-permutations",
            action="store_true",
            default=False,
            help="Only create the PSO and POS permutations",
        )
        index_args["use_patterns"] = arg(
            "--use-patterns",
            choices=["yes", "no"],
            default="yes",
            help="Whether to precompute the so-called patterns used for fast "
            "processing of queries like SELECT ?p (COUNT(DISTINCT ?s) AS ?c) "
            "WHERE { ?s ?p [] ... } GROUP BY ?p",
        )
        index_args["add_has_word_triples"] = arg(
            "--add-has-word-triples",
            action="store_true",
            default=False,
            help="Whether to add `ql:has-word` triples for text literals "
            "(which can then be used for custom text search queries)",
        )
        index_args["has_word_normalization"] = arg(
            "--has-word-normalization",
            choices=["lowercase", "lowercase-no-accents"],
            default=None,
            help="How to normalize the words of the `ql:has-word` triples "
            "(default: `lowercase`; `lowercase-no-accents` also removes "
            "accents, meant for Latin, Greek, or Cyrillic scripts)",
        )
        index_args["text_index"] = arg(
            "--text-index",
            choices=[
                "none",
                "from_text_records",
                "from_literals",
                "from_text_records_and_literals",
            ],
            default="none",
            help="Whether to also build an index for text search"
            "and for which texts",
        )
        index_args["text_words_file"] = arg(
            "--text-words-file",
            type=str,
            default=None,
            help="File with the words for the text index (one line "
            "per word, format: `word or IRI\t0 or 1\tdoc id\t1`)",
        )
        index_args["text_docs_file"] = arg(
            "--text-docs-file",
            type=str,
            default=None,
            help="File with the documents for the text index (one line "
            "per document, format: `id\tdocument text`)",
        )
        index_args["resource_usage_log"] = arg(
            "--resource-usage-log",
            choices=["yes", "no"],
            default="yes",
            help="Whether the index binary writes a TSV log of its RSS "
            "and CPU usage (`<name>.index.resource-usage-log.tsv`)",
        )
        index_args["resource_usage_interval"] = arg(
            "--resource-usage-interval",
            type=positive_int,
            default=1,
            help="Seconds between the samples in the resource-usage log",
        )
        index_args["resource_usage_plot_max_points"] = arg(
            "--resource-usage-plot-max-points",
            type=positive_int,
            default=500,
            help="Maximum number of points per line (RSS and CPU) in "
            "the resource-usage plot. Sampling is unaffected; samples "
            "are bucketed and reduced with max",
        )

        server_args["server_binary"] = arg(
            "--server-binary",
            type=str,
            default="qlever-server",
            help="The binary for starting the server (this requires "
            "that you have compiled QLever on your machine)",
        )
        server_args["host_name"] = arg(
            "--host-name",
            type=str,
            help="The name of the host on which the server listens for "
            "requests",
        )
        server_args["port"] = arg(
            "--port",
            type=int,
            help="The port on which the server listens for requests",
        )
        server_args["access_token"] = arg(
            "--access-token",
            type=str,
            default=None,
            help="The access token for privileged operations",
        )
        server_args["memory_for_queries"] = arg(
            "--memory-for-queries",
            type=str,
            default="5G",
            help="The maximal amount of memory used for query processing"
            " (if a query needs more than what is available, the "
            "query will not be processed)",
        )
        server_args["cache_max_size"] = arg(
            "--cache-max-size",
            type=str,
            default="2G",
            help="The maximal amount of memory used for caching",
        )
        server_args["cache_max_size_single_entry"] = arg(
            "--cache-max-size-single-entry",
            type=str,
            default="1G",
            help="The maximal amount of memory used for caching a single "
            "query result",
        )
        server_args["cache_max_num_entries"] = arg(
            "--cache-max-num-entries",
            type=int,
            default=200,
            help="The maximal number of entries in the cache"
            " (the eviction policy when the cache is full is LRU)",
        )
        server_args["timeout"] = arg(
            "--timeout",
            type=parse_timeout,
            default="30s",
            help="The maximal time a query is allowed to run, for example "
            "`30s` or `5min` (can be increased per query with the URL "
            "parameters `timeout` and `access_token`)",
        )
        server_args["num_threads"] = arg(
            "--num-threads",
            type=int,
            default=8,
            help="The number of threads used for query processing",
        )
        server_args["persist_updates"] = arg(
            "--persist-updates",
            action="store_true",
            default=False,
            help="Persist updates to the index (write updates to disk and "
            "read them back in when restarting the server)",
        )
        server_args["rebuild_index_strategy"] = arg(
            "--rebuild-index-strategy",
            type=str,
            default="manual",
            help="When to rebuild the index from the current data (including "
            'updates): "manual" (only when explicitly requested via '
            f"`{main_command_name} rebuild-index`) or "
            '"automatic:min:max:fraction" (additionally '
            "rebuild automatically in the background once the number of delta "
            "triples reaches the given `fraction` of the number of index "
            "triples, but never below `min` and always at `max`, "
            'e.g. "automatic:10000:1000000:0.1")',
        )
        server_args["rebuild_keep_previous_index_dirs"] = arg(
            "--rebuild-keep-previous-index-dirs",
            choices=[
                "all",
                "none",
                "original-only",
                "most-recent-only",
                "original-and-most-recent",
            ],
            default="original-and-most-recent",
            help="Which `previous.*` index directories the server keeps after "
            "a successful index rebuild, manual or automatic (each rebuild "
            "moves the index that was served so far into such a directory): "
            "all (keep all), "
            "none (delete all), "
            "original-only (keep only the very first), "
            "most-recent-only (keep only the most recently created), "
            "original-and-most-recent (keep both)",
        )
        server_args["set_runtime_parameters"] = arg(
            "--set-runtime-parameters",
            nargs="+",
            default=None,
            metavar="NAME=VALUE",
            help="Space-separated list of runtime parameters to set at "
            "server startup, each in the form `name=value` (for the list of "
            "runtime parameters and their default values, run "
            "`qlever-server --set-runtime-parameter help`; they can also be "
            f"changed while the server is running, via `{main_command_name} "
            "settings`); "
            "parameters given on the command line are merged with those "
            "from the Qleverfile and take precedence for the same name",
        )
        server_args["only_pso_and_pos_permutations"] = arg(
            "--only-pso-and-pos-permutations",
            action="store_true",
            default=False,
            help="Only use the PSO and POS permutations (then each "
            "triple pattern must have a fixed predicate)",
        )
        server_args["use_patterns"] = arg(
            "--use-patterns",
            choices=["yes", "no"],
            default="yes",
            help="Whether to use the patterns precomputed during the index "
            f"build (see `{main_command_name} index --help` for their utility)",
        )
        server_args["metrics_log"] = arg(
            "--metrics-log",
            choices=["yes", "no"],
            default="yes",
            help="Whether to produce the per-query metrics log, a JSONL log of "
            "query start/end events (`.metrics-log.jsonl`)",
        )
        server_args["server_log_mode"] = arg(
            "--server-log-mode",
            choices=["append", "overwrite", "rotate", "no-log"],
            default="rotate",
            help="What to do with the server log of a previous run when "
            "starting the server: `append` = keep it and append, "
            "`overwrite` = remove it (the behavior before this option "
            "existed), `rotate` = move it to `<log>.1`, shifting older "
            "generations up (all are kept), `no-log` = write no server "
            "log at all (in the foreground, the server output goes to "
            "the terminal)",
        )
        server_args["resource_usage_log"] = arg(
            "--resource-usage-log",
            choices=["yes", "no"],
            default="yes",
            help="Whether the server writes a TSV log of its RSS and "
            "CPU usage (`<name>.server.resource-usage-log.tsv`)",
        )
        server_args["resource_usage_interval"] = arg(
            "--resource-usage-interval",
            type=positive_int,
            default=2,
            help="Seconds between the samples in the resource-usage log",
        )
        server_args["use_text_index"] = arg(
            "--use-text-index",
            choices=["yes", "no"],
            default="no",
            help="Whether to use the text index (requires that one was "
            f"built, see `{main_command_name} index`)",
        )
        server_args["preload_materialized_views"] = arg(
            "-l",
            "--preload-materialized-views",
            nargs="+",
            default=None,
            help="Names of one or more materialized views to preload on "
            "startup",
        )
        server_args["warmup_cmd"] = arg(
            "--warmup-cmd",
            type=str,
            help="Command executed after the server has started "
            f" (executed as part of `{main_command_name} start` unless "
            f" `--no-warmup` is specified, or with `{main_command_name} warmup`)",
        )
        server_args["enable_metrics"] = arg(
            "--enable-metrics",
            type=bool_type,
            default=False,
            help="Enable the metrics endpoint at `/metrics` (only available with the access token)",
        )

        runtime_args["system"] = arg(
            "--system",
            type=str,
            choices=Containerize.supported_systems() + ["native"],
            default="docker",
            help=(
                "Whether to run commands like `index` or `start` "
                "natively or in a container, and if in a container, "
                "which system to use"
            ),
        )
        runtime_args["image"] = arg(
            "--image",
            type=str,
            default="docker.io/adfreiburg/qlever",
            help="The name of the image when running in a container",
        )
        runtime_args["index_container"] = arg(
            "--index-container",
            type=str,
            help=f"The name of the container used by `{main_command_name} index`",
        )
        runtime_args["server_container"] = arg(
            "--server-container",
            type=str,
            help=f"The name of the container used by `{main_command_name} start`",
        )
        runtime_args["restart_policy"] = arg(
            "--restart-policy",
            type=str,
            choices=["no", "always", "unless-stopped", "on-failure"],
            default=None,
            help="Restart policy for the server, that is, whether it is "
            "restarted automatically after a crash. Applies to a server in "
            "a container and, on Linux, to a native server, which then runs "
            "as a systemd user service (where `unless-stopped` means "
            "`always`). On a system without systemd, `start` fails if the "
            "policy was set explicitly (default: unless-stopped)",
        )
        runtime_args["restart_delay"] = arg(
            "--restart-delay",
            type=str,
            default="0",
            help="How long to wait before a crashed server is restarted, "
            "in systemd time syntax (like `5s` or `1min`). Only for a native "
            "server that runs as a systemd user service (see "
            "`--restart-policy`)",
        )
        runtime_args["restart_limit"] = arg(
            "--restart-limit",
            type=positive_int,
            default=10,
            help="How many starts of the server are allowed within "
            "`--restart-limit-interval`. A server that crashes right after "
            "each start is not restarted any more once this limit is "
            "reached. Only for a native server that runs as a systemd user "
            "service",
        )
        runtime_args["restart_limit_interval"] = arg(
            "--restart-limit-interval",
            type=str,
            default="1h",
            help="The interval for `--restart-limit`, in systemd time "
            "syntax (like `1h` or `30min`). Only for a native server that "
            "runs as a systemd user service",
        )
        runtime_args["seccomp_profile"] = arg(
            "--seccomp-profile",
            type=str,
            default=None,
            help=(
                "Path to a seccomp profile (JSON file) for the server "
                "container, passed to the container engine as "
                "`--security-opt seccomp=<path>`; for example, to allow "
                "the io_uring syscalls that the default profile blocks "
                "(default: none, that is, the container engine's default "
                "profile is used)"
            ),
        )

        ui_args["ui_port"] = arg(
            "--ui-port",
            type=int,
            default=8176,
            help=(
                f"The port of the Qlever UI when running `{main_command_name} ui`"
            ),
        )
        ui_args["ui_config"] = arg(
            "--ui-config",
            type=str,
            default="default",
            help="The name of the backend configuration for the QLever UI"
            " (this determines AC queries and example queries)",
        )
        ui_args["benchmark_queries_url"] = arg(
            "--benchmark-queries-url",
            type=str,
            default=None,
            help=(
                f"The URL of the queries for `{main_command_name} "
                "benchmark-queries` when neither --queries-tsv nor "
                "--queries-yml is given; the response can be TSV (as provided "
                "by the old QLever UI) or JSON (as provided by the new QLever "
                "UI, for example "
                "https://ui.qlever.dev/ui-api/endpoints/wikidata/examples/) "
                "(default: the example queries of the old QLever UI, "
                "https://qlever.dev/api/examples/<ui-config>)"
            ),
        )
        ui_args["ui_system"] = arg(
            "--ui-system",
            type=str,
            choices=Containerize.supported_systems(),
            default="docker",
            help=(
                f"Which container system to use for `{main_command_name} ui` "
                f"(unlike for `{main_command_name} index` and "
                f'`{main_command_name} start`, "native" is not yet supported '
                "here)"
            ),
        )
        ui_args["ui_image"] = arg(
            "--ui-image",
            type=str,
            default="docker.io/adfreiburg/qlever-ui",
            help=f"The name of the image used for `{main_command_name} ui`",
        )
        ui_args["ui_container"] = arg(
            "--ui-container",
            type=str,
            help=f"The name of the container used for `{main_command_name} ui`",
        )

        return all_args

    @staticmethod
    def read(qleverfile_path: Path, engine_short_name: str) -> ConfigParser:
        """
        Read the given Qleverfile (the function assumes that it exists) and
        return a `ConfigParser` object with all the options and their values.

        NOTE: The keys have the same hierarchical structure as the keys in
        `all_arguments()`. The Qleverfile may contain options that are not
        defined in `all_arguments()`. They can be used as temporary variables
        to define other options, but cannot be accessed by the commands later.
        """

        # Read the Qleverfile.
        defaults = {"random": "83724324hztz", "version": "01.01.01"}
        config = ConfigParser(
            interpolation=ExtendedInterpolation(), defaults=defaults
        )
        try:
            config.read(qleverfile_path)
        except Exception as e:
            raise QleverfileException(f"Error parsing {qleverfile_path}: {e}")

        # Iterate over all sections and options and check if there are any
        # values of the form $$(...) that need to be replaced.
        for section in config.sections():
            for option in config[section]:
                value = config[section][option]
                match = re.match(r"^\$\((.*)\)$", value)
                if match:
                    try:
                        value = subprocess.check_output(
                            match.group(1),
                            shell=True,
                            text=True,
                            stderr=subprocess.STDOUT,
                        ).strip()
                    except Exception as e:
                        log.info("")
                        log.error(
                            f"Error evaluating {value} for option "
                            f"{section}.{option.upper()} in "
                            f"{qleverfile_path}:"
                        )
                        log.info("")
                        log.info(e.output if hasattr(e, "output") else e)
                        exit(1)
                    config[section][option] = value

        # Make sure that all the sections are there.
        for section in ["data", "index", "server", "runtime", "ui"]:
            if section not in config:
                config[section] = {}

        # Add default values that are based on other values.
        index = config["index"]
        server = config["server"]
        if "name" in config["data"]:
            name = config["data"]["name"]
            runtime = config["runtime"]
            if "server_container" not in runtime:
                runtime["server_container"] = (
                    f"{engine_short_name}.server.{name}"
                )
            if "index_container" not in runtime:
                runtime["index_container"] = (
                    f"{engine_short_name}.index.{name}"
                )
            if "ui_container" not in config["ui"]:
                config["ui"]["ui_container"] = f"qlever.ui.{name}"
            if "text_words_file" not in index:
                index["text_words_file"] = f"{name}.wordsfile.tsv"
            if "text_docs_file" not in index:
                index["text_docs_file"] = f"{name}.docsfile.tsv"

        if index.get("text_index", "none") != "none":
            server["use_text_index"] = "yes"
        if index.get("only_pso_and_pos_permutations", "false") == "true":
            index["use_patterns"] = "no"
        if index.get("use_patterns", None) == "no":
            server["use_patterns"] = "no"

        # Add other non-trivial default values.
        try:
            if config["server"].get("host_name") is None:
                config["server"]["host_name"] = socket.gethostname()
        except Exception:
            log.warning(
                "Could not get the hostname, using `localhost` as default"
            )

        # Return the parsed Qleverfile with the added inherited values.
        return config

    @staticmethod
    def filter(
        qleverfile_path: Path, options_included: dict[str, list[str] | None]
    ) -> RawConfigParser:
        """
        Given a filter criteria (key: section_header, value: list[options]),
        return a RawConfigParser object to create a new filtered Qleverfile
        with only the specified sections and options (a value of `None` keeps
        every option of the section, an empty list keeps the section without
        options). Mainly to be used by `qeval` for the `setup-config` command
        of non-qlever engines.
        """
        # Read the Qleverfile.
        config = RawConfigParser()
        config.optionxform = str  # Preserve case sensitivity of keys
        config.read(qleverfile_path)

        filtered_config = RawConfigParser()
        filtered_config.optionxform = str

        for section, desired_fields in options_included.items():
            if config.has_section(section):
                filtered_config.add_section(section)

                # Without a list of fields, copy all of them.
                if desired_fields is None:
                    for field, value in config.items(section):
                        filtered_config.set(section, field, value)
                else:
                    for desired_field in desired_fields:
                        if config.has_option(section, desired_field):
                            value = config.get(section, desired_field)
                            filtered_config.set(section, desired_field, value)

        return filtered_config
