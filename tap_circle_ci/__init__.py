#!/usr/bin/env python3
# pylint: disable=E1121
"""tap-circle-ci module."""
import sys

from singer import get_logger, utils
from singer.metrics import Counter, Timer

from tap_circle_ci import nango
from tap_circle_ci.discover import discover
from tap_circle_ci.exceptions import ClientError
from tap_circle_ci.sync import sync

REQUIRED_CONFIG_KEYS = ["start_date"]
LOGGER = get_logger()


@utils.handle_top_exception(LOGGER)
def main():
    """performs sync and/or discovery."""
    args = utils.parse_args(REQUIRED_CONFIG_KEYS)
    if nango.uses_nango(args.config):
        args.config["token"] = nango.nango_api_key(args.config)
    if not args.config.get("token"):
        raise ClientError("No CircleCI token provided.")
    if args.discover:
        discover(args.config).dump()
    else:
        sync(args.config, args.state, args.catalog or discover(args.config))


if __name__ == "__main__":
    main()
