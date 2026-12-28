import asyncio
import re
from uuid import UUID, uuid4

import pytest
from conftest import run_on_server
from postgres_faults import unreachable_database
from sqlalchemy.ext.asyncio import async_sessionmaker

from webhook_relay.cli import main
from webhook_relay.clock import SystemClock
from webhook_relay.database import Database, create_engine
from webhook_relay.ids import IdPrefix, format_id
from webhook_relay.services.api_keys import ApiKeyService
from webhook_relay.settings import DatabaseSettings


@pytest.fixture(autouse=True)
def use_test_database(database: DatabaseSettings, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WEBHOOK_RELAY_DATABASE_NAME", database.database_name)
    # The CLI must work without it.
    monkeypatch.delenv("WEBHOOK_RELAY_ENCRYPTION_KEY", raising=False)


def authenticate(settings: DatabaseSettings, api_key: str) -> UUID | None:
    async def run() -> UUID | None:
        engine = create_engine(settings)
        try:
            service = ApiKeyService(Database(async_sessionmaker(engine)), SystemClock())
            return await service.authenticate(api_key)
        finally:
            await engine.dispose()

    return asyncio.run(run())


def test_key_lifecycle(database: DatabaseSettings, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["customers", "create", "--name", "Acme Ltd"]) == 0
    customer = capsys.readouterr().out.strip()
    assert re.fullmatch(r"cus_[0-9a-f]{32}", customer)

    assert main(["api-keys", "create", "--customer", customer]) == 0
    match = re.fullmatch(
        r"id:  (key_[0-9a-f]{32})\nkey: (whr_[A-Za-z0-9_-]{43})\n", capsys.readouterr().out
    )
    assert match is not None
    key_id, api_key = match.groups()
    owner = authenticate(database, api_key)
    assert owner is not None
    assert format_id(IdPrefix.CUSTOMER, owner) == customer

    assert main(["api-keys", "list", "--customer", customer]) == 0
    listing = capsys.readouterr().out
    assert key_id in listing
    assert api_key[:8] in listing
    assert api_key[:9] not in listing

    assert main(["api-keys", "revoke", key_id]) == 0
    assert capsys.readouterr().out == "Revoked\n"
    assert authenticate(database, api_key) is None

    assert main(["api-keys", "revoke", key_id]) == 0
    assert capsys.readouterr().out == "Already revoked\n"


@pytest.mark.parametrize(("length", "expected"), [(0, 1), (1, 0), (200, 0), (201, 1)])
def test_customer_name_length(
    length: int, expected: int, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["customers", "create", "--name", "n" * length]) == expected
    assert ("1 to 200 characters" in capsys.readouterr().err) == bool(expected)


@pytest.mark.parametrize("name", ["two\nlines", "bad \udcff byte"])
def test_customer_name_must_be_printable(name: str) -> None:
    assert main(["customers", "create", "--name", name]) == 1


def test_unknown_ids(capsys: pytest.CaptureFixture[str]) -> None:
    customer = format_id(IdPrefix.CUSTOMER, uuid4())
    assert main(["api-keys", "create", "--customer", customer]) == 1
    assert main(["api-keys", "list", "--customer", customer]) == 1
    assert main(["api-keys", "revoke", format_id(IdPrefix.API_KEY, uuid4())]) == 1
    output = capsys.readouterr()
    assert output.out == ""
    assert output.err == "Customer not found\nCustomer not found\nAPI key not found\n"


def test_key_pasted_instead_of_its_id_is_not_repeated(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit):
        main(["api-keys", "revoke", "whr_pasted-by-accident"])
    error = capsys.readouterr().err
    assert "expected an id that starts with key_" in error
    assert "pasted-by-accident" not in error


def test_database_error_shows_only_its_type(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("WEBHOOK_RELAY_DATABASE_NAME", "no_such_database_here")
    assert main(["customers", "create", "--name", "Acme"]) == 1
    error = capsys.readouterr().err
    assert re.fullmatch(r"Database error: \w+\n", error)


def test_unreachable_database(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    down = unreachable_database()
    monkeypatch.setenv("WEBHOOK_RELAY_DATABASE_HOST", down.database_host)
    monkeypatch.setenv("WEBHOOK_RELAY_DATABASE_PORT", str(down.database_port))
    assert main(["customers", "create", "--name", "Acme"]) == 1
    assert "The database is not available\n" in capsys.readouterr().err


def test_connection_is_closed_after_a_command(
    postgres_server: DatabaseSettings, database: DatabaseSettings
) -> None:
    assert main(["customers", "create", "--name", "Acme"]) == 0
    # Fails if a session is still using the database.
    name = database.database_name
    asyncio.run(run_on_server(postgres_server, f"ALTER DATABASE {name} RENAME TO {name}_x"))
    asyncio.run(run_on_server(postgres_server, f"ALTER DATABASE {name}_x RENAME TO {name}"))
