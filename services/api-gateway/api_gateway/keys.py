# services/api-gateway/api_gateway/keys.py
"""Create an API key and the matching `GATEWAY_API_KEYS` entry.

    uv run python -m api_gateway.keys --name ui --scopes read

Prints the key (give it to the client, store it nowhere else) and the entry
to append to `GATEWAY_API_KEYS` in `.env`.
"""

import argparse

from api_gateway.auth import SCOPES, hash_key, new_key, parse_clients


def entry(name: str, scopes: list[str], key: str) -> str:
    line = f"{name}:{'+'.join(sorted(set(scopes)))}:{hash_key(key)}"
    parse_clients(line)  # validates name and scopes
    return line


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m api_gateway.keys")
    parser.add_argument("--name", required=True, help="client name, e.g. ui")
    parser.add_argument(
        "--scopes",
        required=True,
        help=f"'+'-separated, among {'+'.join(sorted(SCOPES))}",
    )
    args = parser.parse_args(argv)
    key = new_key()
    print(f"key:   {key}")
    print(f"entry: {entry(args.name, args.scopes.split('+'), key)}")


if __name__ == "__main__":
    main()
