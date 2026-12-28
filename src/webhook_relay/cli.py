"""Command line for operators: customers and API keys."""

import argparse
import asyncio
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy.ext.asyncio import async_sessionmaker

from webhook_relay.clock import SystemClock
from webhook_relay.database import DATABASE_ERRORS, Database, create_engine
from webhook_relay.errors import WebhookRelayError
from webhook_relay.ids import IdPrefix, format_id, parse_id
from webhook_relay.services.api_keys import ApiKeyService
from webhook_relay.services.customers import CustomerService
from webhook_relay.settings import ConfigurationError, DatabaseSettings, load_settings


def main(argv: Sequence[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    try:
        settings = load_settings(DatabaseSettings)
        asyncio.run(_run(arguments, settings))
    except (ConfigurationError, WebhookRelayError) as error:
        print(error, file=sys.stderr)
        return 1
    except DATABASE_ERRORS as error:
        # Only the type, because the message can repeat stored data.
        print(f"Database error: {type(error).__name__}", file=sys.stderr)
        return 1
    return 0


async def _run(arguments: argparse.Namespace, settings: DatabaseSettings) -> None:
    engine = create_engine(settings)
    database = Database(async_sessionmaker(engine, expire_on_commit=False))
    clock = SystemClock()
    try:
        match arguments.resource, arguments.action:
            case "customers", "create":
                customer_id = await CustomerService(database, clock).create(arguments.name)
                print(format_id(IdPrefix.CUSTOMER, customer_id))
            case "api-keys", "create":
                await _create_key(ApiKeyService(database, clock), arguments.customer)
            case "api-keys", "list":
                await _list_keys(ApiKeyService(database, clock), arguments.customer)
            case "api-keys", "revoke":
                changed = await ApiKeyService(database, clock).revoke(arguments.key)
                print("Revoked" if changed else "Already revoked")
    finally:
        await engine.dispose()


async def _create_key(service: ApiKeyService, customer_id: UUID) -> None:
    created = await service.create(customer_id)
    print(f"id:  {format_id(IdPrefix.API_KEY, created.id)}")
    print(f"key: {created.plaintext}")
    print("Store the key now. It cannot be shown again.", file=sys.stderr)


async def _list_keys(service: ApiKeyService, customer_id: UUID) -> None:
    keys = await service.list_for_customer(customer_id)
    print(f"{'ID':<36}  {'PREFIX':<8}  {'CREATED':<20}  REVOKED")
    for key in keys:
        print(
            format_id(IdPrefix.API_KEY, key.id),
            key.display_prefix,
            _format_time(key.created_at),
            _format_time(key.revoked_at) if key.revoked_at else "-",
            sep="  ",
        )


def _format_time(value: datetime) -> str:
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _customer_id(text: str) -> UUID:
    return _parse_id(IdPrefix.CUSTOMER, text)


def _key_id(text: str) -> UUID:
    return _parse_id(IdPrefix.API_KEY, text)


def _parse_id(prefix: IdPrefix, text: str) -> UUID:
    value = parse_id(prefix, text)
    if value is None:
        # Does not repeat the text: someone may paste the key itself instead of its id.
        raise argparse.ArgumentTypeError(f"expected an id that starts with {prefix}_")
    return value


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="webhook-relay", description=__doc__)
    resources = parser.add_subparsers(dest="resource", required=True)

    customers = resources.add_parser("customers", help="manage customers")
    actions = customers.add_subparsers(dest="action", required=True)
    create = actions.add_parser("create", help="create a customer and print its id")
    create.add_argument("--name", required=True)

    api_keys = resources.add_parser("api-keys", help="manage API keys")
    actions = api_keys.add_subparsers(dest="action", required=True)
    create = actions.add_parser("create", help="create a key and print it once")
    create.add_argument("--customer", required=True, type=_customer_id, metavar="ID")
    list_keys = actions.add_parser("list", help="show ids, prefixes and dates of keys")
    list_keys.add_argument("--customer", required=True, type=_customer_id, metavar="ID")
    revoke = actions.add_parser("revoke", help="stop a key from working at once")
    revoke.add_argument("key", type=_key_id, metavar="KEY_ID")
    return parser


if __name__ == "__main__":
    sys.exit(main())
