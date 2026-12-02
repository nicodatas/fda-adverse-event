"""Bronze ingestion tests: URL hygiene for the openFDA pagination links.

openFDA returns `Link: <...>; rel="next"` headers whose URLs embed the API
key as a query parameter. `clean_url` strips it before the URL is stored in
the checkpoint (which is logged), so no credential can leak into logs.
"""
import pytest


@pytest.mark.parametrize(
    "url,expected",
    [
        # key removed, other parameters preserved in order
        (
            "https://api.fda.gov/drug/event.json?search=x&api_key=SECRET&limit=100",
            "https://api.fda.gov/drug/event.json?search=x&limit=100",
        ),
        # parameter name matching is case-insensitive
        (
            "https://api.fda.gov/drug/event.json?API_KEY=SECRET&limit=100",
            "https://api.fda.gov/drug/event.json?limit=100",
        ),
        # URLs without a key are returned unchanged
        (
            "https://api.fda.gov/drug/event.json?search=x&limit=100",
            "https://api.fda.gov/drug/event.json?search=x&limit=100",
        ),
        # URLs without a query string survive untouched
        (
            "https://api.fda.gov/drug/event.json",
            "https://api.fda.gov/drug/event.json",
        ),
    ],
)
def test_clean_url_strips_api_key(bronze, url, expected):
    assert bronze["clean_url"](url) == expected


def test_clean_url_keeps_other_query_values(bronze):
    url = "https://api.fda.gov/drug/event.json?search=safetyreportid%3A*&api_key=SECRET&limit=1000&sort=receivedate:asc"
    cleaned = bronze["clean_url"](url)
    assert "api_key" not in cleaned.lower()
    assert "SECRET" not in cleaned
    assert "search=safetyreportid" in cleaned
    assert "limit=1000" in cleaned
    assert "sort=receivedate" in cleaned
