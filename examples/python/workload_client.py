"""Query QoD Flight SQL with this process's cloud identity (WORKLOAD_IDENTITY.md)."""

import argparse

from qod_cli.config import load_settings
from qod_cli.sql import SqlClient


def main() -> None:
    parser = argparse.ArgumentParser(description="Query QoD Flight SQL with a workload identity.")
    parser.add_argument("--profile", required=True, help="QoD connection profile")
    parser.add_argument(
        "--workload",
        default="aws",
        help="The identity's kind (aws, azure, gcp, oidc; azure needs QOD_WORKLOAD_AUDIENCE or the "
        "profile's workload_audience, oidc QOD_WORKLOAD_TOKEN_FILE or workload_token_file)",
    )
    args = parser.parse_args()

    settings = load_settings(args.profile, overrides={"workload": args.workload})
    with SqlClient.connect(settings) as client:
        print(client.query("SELECT 1").to_pylist())


if __name__ == "__main__":
    main()
