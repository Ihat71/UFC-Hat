import sqlite3 as sq
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

from my_app.repositories.api_repository import ApiRepository
from my_app.services.api_service import ApiService


WEIGHT_HASH = {
    "p4p": None,
    "Flyweight": "125 lbs.",
    "Bantamweight": "135 lbs.",
    "Featherweight": "145 lbs.",
    "Lightweight": "155 lbs.",
    "Welterweight": "170 lbs.",
    "Middleweight": "185 lbs.",
    "LightHeavyweight": "205 lbs.",
    "Heavyweight": "205 lbs.",
}


@pytest.fixture
def api_layers(tmp_path):
    db_path = tmp_path / "api_layers.db"
    conn = sq.connect(db_path)
    cur = conn.cursor()
    cur.execute("CREATE TABLE users (id INTEGER PRIMARY KEY AUTOINCREMENT, username TEXT UNIQUE, hash TEXT NOT NULL)")
    cur.execute(
        """
        CREATE TABLE fighters (
            fighter_id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            weight TEXT,
            country TEXT,
            team TEXT,
            picture TEXT
        )
        """
    )
    cur.execute("CREATE TABLE elo (fighter_id INTEGER PRIMARY KEY, elo REAL NOT NULL)")
    cur.execute("CREATE TABLE events (event_id INTEGER PRIMARY KEY, event_url TEXT NOT NULL, event_date TEXT NOT NULL)")

    fighters = [
        (1, "Conor McGregor", "155 lbs.", "Ireland", "SBG", ""),
        (2, "Khabib Nurmagomedov", "155 lbs.", "Russia", "AKA", ""),
        (3, "Francis Ngannou", "265 lbs.", "Cameroon", "Xtreme Couture", ""),
    ]
    cur.executemany(
        "INSERT INTO fighters (fighter_id, name, weight, country, team, picture) VALUES (?, ?, ?, ?, ?, ?)",
        fighters,
    )
    cur.executemany("INSERT INTO elo (fighter_id, elo) VALUES (?, ?)", [(1, 1510.0), (2, 1600.0), (3, 1700.0)])
    cur.execute(
        "INSERT INTO events (event_id, event_url, event_date) VALUES (?, ?, ?)",
        (100, "http://example.com/event/100", "January 01, 2024"),
    )
    conn.commit()
    conn.close()

    repo = ApiRepository(str(db_path))
    service = ApiService(repository=repo, weight_hash=WEIGHT_HASH)
    yield repo, service


def test_repository_get_fighters_filtered_by_weight(api_layers):
    repo, _ = api_layers
    fighters = repo.get_fighters_filtered("Lightweight", None, None, WEIGHT_HASH)
    assert len(fighters) == 2
    assert {fighter["name"] for fighter in fighters} == {"Conor McGregor", "Khabib Nurmagomedov"}


def test_repository_get_fighters_filtered_heavyweight(api_layers):
    repo, _ = api_layers
    fighters = repo.get_fighters_filtered("Heavyweight", None, None, WEIGHT_HASH)
    assert len(fighters) == 1
    assert fighters[0]["name"] == "Francis Ngannou"


def test_repository_get_rankings_sorted_desc(api_layers):
    repo, _ = api_layers
    fighters = repo.get_rankings("p4p", WEIGHT_HASH)
    assert [fighter["fighter_id"] for fighter in fighters] == [3, 2, 1]


def test_service_register_then_authenticate_success(api_layers):
    _, service = api_layers
    ok, message = service.register_user("test_user", "very_secure_password")
    assert ok is True
    assert message == ""

    user_id = service.authenticate("test_user", "very_secure_password")
    assert isinstance(user_id, int)


def test_service_register_duplicate_user(api_layers):
    _, service = api_layers
    first_ok, _ = service.register_user("duplicate_user", "very_secure_password")
    second_ok, second_message = service.register_user("duplicate_user", "another_secure_password")

    assert first_ok is True
    assert second_ok is False
    assert second_message == "Already registered!"


def test_service_search_data_returns_expected_matches(api_layers):
    _, service = api_layers
    payload = service.search_data("Conor")
    assert payload["matched_number"] >= 1
    names = {fighter["name"] for fighter in payload["fighters_list"]}
    assert "Conor McGregor" in names

