#!/usr/bin/python3

'''Utility to validate crucible run file JSON'''

from blockbreaker import load_json_file,validate_schema
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from rickshaw_lib.remote_network import plan_network

def process_options():
    """Handle the CLI argument parsing options"""

    parser = argparse.ArgumentParser(description = "Get a config block from crucible run file")

    parser.add_argument("--json",
                        dest = "json_file",
                        help = "Crucible run-file JSON",
                        required = True,
                        type = str)

    args = parser.parse_args()
    return args

def validate(filename):
    """Validate json with generic schema and endpoint specific schema"""
    err_msg=None
    input_json = load_json_file(filename)
    if input_json is None:
        err_msg=f"Failed to load run-file JSON { filename }"
        rc=1
        print(f"ERROR: { err_msg }", file=sys.stderr)
        return rc

    if not validate_schema(input_json):
        err_msg=f"Failed to validate run-file JSON { filename } against schema."
        rc=2

    for json_blk in input_json["endpoints"]:
        endpoint_type = json_blk["type"]
        if not validate_schema(json_blk, endpoint_type + ".json"):
            err_msg=(
                f"Failed to validate the 'endpoints' block from "
                f" the JSON run-file { filename } against the "
                f"{ endpoint_type }'s schema."
            )
            rc=3

    if err_msg is None:
        try:
            plan_network(input_json)
        except ValueError as exc:
            err_msg = f"Invalid remotehosts network: {exc}"
            rc = 3

    if err_msg is not None:
        print(f"ERROR: { err_msg }", file=sys.stderr)
        return rc

    print(f"[ OK ] run-file JSON { filename } validated!")
    return 0

def main():
    """Main function of the validate.py utility"""
    global args
    return validate(args.json_file) 

if __name__ == "__main__":
    args = process_options()
    exit(main())
