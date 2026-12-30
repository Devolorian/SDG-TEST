"""Deploy to Snowflake: check that both pipeline roles work, then run the generated setup.sql files.

    python ci/deploy_snowflake.py dev|prod

Runs in GitHub Actions, where it signs in with the job's own short-lived OIDC token, or locally with
SNOWFLAKE_USER and SNOWFLAKE_PRIVATE_KEY_PATH. Tables of the vault and the mart are not created here: dbt
creates and extends them during a run. Safe to run again.
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import urllib.parse
import urllib.request
from io import StringIO
from pathlib import Path

import snowflake.connector
import yaml
from snowflake.connector.util_text import split_statements

ROOT = Path(__file__).resolve().parents[1]


def github_token(account: str) -> str:
    """The job's OIDC token, valid only for this Snowflake account."""
    audience = urllib.parse.quote(f"https://{account.lower()}.snowflakecomputing.com", safe="")
    request = urllib.request.Request(
        f"{os.environ['ACTIONS_ID_TOKEN_REQUEST_URL']}&audience={audience}",
        headers={"Authorization": f"Bearer {os.environ['ACTIONS_ID_TOKEN_REQUEST_TOKEN']}"})
    with urllib.request.urlopen(request, timeout=30) as response:
        token = json.load(response)["value"]
    print(f"::add-mask::{token}\n::add-mask::{account.lower()}")  # hides both in the log
    payload = token.split(".")[1]
    claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    # Not a secret. It must equal SUBJECT of the user in ci/snowflake_ci_users.sql.
    print(f"GitHub subject: {claims['sub']}")
    return token


def sign_in(dry: bool) -> dict:
    if dry:
        return {"account": "emulator", "user": "emulator", "password": "emulator"}
    account = os.environ["SNOWFLAKE_ACCOUNT"]
    if not account:
        raise SystemExit("SNOWFLAKE_ACCOUNT is empty. Set the GitHub secret, see docs/ci-cd.md")
    if "ACTIONS_ID_TOKEN_REQUEST_URL" in os.environ:
        return {"account": account, "authenticator": "WORKLOAD_IDENTITY", "workload_identity_provider": "OIDC", "token": github_token(account)}
    return {"account": account, "user": os.environ["SNOWFLAKE_USER"], "private_key_file": os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("env")
    parser.add_argument("--dry-sign-in", action="store_true", help="for the emulator in CI: no real sign-in")
    args = parser.parse_args()
    env = yaml.safe_load((ROOT / "metadata/platform.yml").read_text(encoding="utf-8"))["environments"][args.env]
    scripts = sorted((ROOT / "generated/sql").glob("*/setup.sql"))
    # The package is generated for one environment; a mix-up would put dev objects into prod.
    for script in scripts:
        if f" {env['database']}." not in script.read_text(encoding="utf-8"):
            raise SystemExit(f"{script.relative_to(ROOT)} was not generated for '{args.env}'")
    if not scripts:
        raise SystemExit("No generated/sql/*/setup.sql. Run: sdg-meta build")

    login = sign_in(args.dry_sign_in)
    for step in ("transform", "load"):  # setup.sql belongs to the load role, as in the DAG
        with snowflake.connector.connect(**login, **env[step], database=env["database"]) as connection:
            cursor = connection.cursor()
            # A wrong role, warehouse or database does not fail the sign-in itself.
            for kind, name in (("ROLE", env[step]["role"]), ("WAREHOUSE", env[step]["warehouse"]), ("DATABASE", env["database"])):
                cursor.execute(f"USE {kind} {name}")
            print(f"{step}: role {env[step]['role']} can use {env[step]['warehouse']} and {env['database']}")
            if step == "load":
                for script in scripts:
                    count = skipped = 0
                    for statement, _ in split_statements(StringIO(script.read_text(encoding="utf-8")), remove_comments=True):
                        if not statement or not statement.strip(" ;\n"):
                            continue
                        if args.dry_sign_in and statement.lstrip().upper().startswith("COMMENT ON SCHEMA"):
                            skipped += 1  # the emulator does not support it
                            continue
                        cursor.execute(statement)
                        count += 1
                    print(f"{script.relative_to(ROOT)}: {count} statements done" + (f", {skipped} skipped on the emulator" if skipped else ""))


if __name__ == "__main__":
    main()
