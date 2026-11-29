import os
import sqlite3 as sq
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))
if str(PROJECT_ROOT / "my_app") not in sys.path:
    sys.path.append(str(PROJECT_ROOT / "my_app"))

import my_app.scraper as scraper


class FakeResponse:
    def __init__(self, text, status_code=200):
        self.text = text
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError("HTTP error")


class FakeSession:
    def __init__(self, html_map):
        self.html_map = html_map

    def get(self, url):
        return FakeResponse(self.html_map[url])


@pytest.fixture
def sample_fighters_html():
    return """
    <html>
        <body>
            <table>
                <tbody>
                    <tr><th>header</th></tr>
                    <tr>
                        <td><a href="http://fighter/1">Conor</a></td>
                        <td><a href="#">McGregor</a></td>
                        <td><a href="#">The Notorious</a></td>
                        <td>5'9"</td>
                        <td>155 lbs.</td>
                        <td>74"</td>
                        <td>Southpaw</td>
                        <td>22</td>
                        <td>6</td>
                        <td>0</td>
                        <td><img src="belt.png" /></td>
                    </tr>
                </tbody>
            </table>
        </body>
    </html>
    """


def test_get_ufc_fighters_parses_single_fighter(monkeypatch, sample_fighters_html):
    html_map = {f"http://ufcstats.com/statistics/fighters?char={char}&page=all": sample_fighters_html for char in "abcdefghijklmnopqrstuvwxyz"}

    monkeypatch.setattr(scraper.requests, "Session", lambda: FakeSession(html_map))

    fighters = scraper.get_ufc_fighters()

    assert len(fighters) == 1
    assert fighters[0]["first_name"] == "Conor"
    assert fighters[0]["last_name"] == "McGregor"
    assert fighters[0]["belt"] == "Champ"
    assert fighters[0]["url"] == "http://fighter/1"


def test_get_fighter_records_returns_weight_class(monkeypatch, tmp_path):
    records_html = """
    <html><body><table><tbody>
        <tr><th>header</th></tr>
        <tr>
            <td><i>Win</i></td>
            <td><p>Conor McGregor</p><p>Dustin Poirier</p></td>
            <td></td><td></td><td></td><td></td>
            <td><a>UFC 300</a><p>UFC 300</p><p>Jan. 01, 2024</p></td>
            <td><p>KO/TKO</p><p>Punches</p></td>
            <td><p>2</p></td>
            <td><p>1:23</p></td>
        </tr>
    </tbody></table></body></html>
    """
    event_html = """
    <html><body><table><tbody>
        <tr>
            <td></td>
            <td><p>Conor McGregor</p><p>Dustin Poirier</p></td>
            <td></td><td></td><td></td><td></td>
            <td><p>Lightweight</p></td>
        </tr>
    </tbody></table></body></html>
    """
    fighter_url = "http://fighter/1"
    event_url = "http://event/300"
    html_map = {fighter_url: records_html, event_url: event_html}
    monkeypatch.setattr(scraper.requests, "Session", lambda: FakeSession(html_map))

    db_file = tmp_path / "ufc-test.db"
    with sq.connect(db_file) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE events (event_id INTEGER PRIMARY KEY, event_url TEXT NOT NULL, event_date TEXT NOT NULL)")
        cur.execute(
            "INSERT INTO events (event_id, event_url, event_date) VALUES (?, ?, ?)",
            (1, event_url, "January 01, 2024"),
        )
        conn.commit()

    monkeypatch.setattr(scraper, "db_path", str(db_file))

    records = scraper.get_fighter_records(fighter_url)

    assert records is not None
    assert len(records) == 1
    assert records[0]["win_loss"].lower() == "win"
    assert records[0]["weight_class"] == "Lightweight"
