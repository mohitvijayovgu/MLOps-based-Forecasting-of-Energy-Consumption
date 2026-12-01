"""EIAClient: pagination, retries, fatal errors, key masking. All HTTP is mocked."""
import pytest
import responses

from pjm_forecast.ingestion.eia_client import EIAClient, EIAError, mask_key

URL = "https://api.eia.gov/v2/electricity/rto/region-data/data/"


def page(rows, total):
    return {"response": {"total": str(total), "data": rows}}


def make_client(settings):
    return EIAClient(settings, sleep=lambda s: None)  # no real waiting in tests


@responses.activate
def test_pagination_follows_offset(settings):
    rows_a = [{"period": "2024-01-01T00", "type": "D", "value": "1"}] * 5000
    rows_b = [{"period": "2024-01-01T01", "type": "D", "value": "2"}] * 1200
    responses.get(URL, json=page(rows_a, 6200))
    responses.get(URL, json=page(rows_b, 6200))
    client = make_client(settings)
    rows = client.fetch("2024-01-01T00", "2024-03-01T00")
    assert len(rows) == 6200
    assert client.request_count == 2
    assert "offset=5000" in responses.calls[1].request.url


@responses.activate
def test_retries_on_rate_limit_then_succeeds(settings):
    responses.get(URL, status=429, json={"error": {"code": "OVER_RATE_LIMIT"}})
    responses.get(URL, status=503)
    responses.get(URL, json=page([{"period": "2024-01-01T00", "type": "D", "value": "1"}], 1))
    client = make_client(settings)
    assert len(client.fetch("2024-01-01T00", "2024-01-01T00")) == 1
    assert client.request_count == 3


@responses.activate
def test_json_error_body_is_retried(settings):
    responses.get(URL, json={"error": "temporary problem"})
    responses.get(URL, json=page([], 0))
    assert make_client(settings).fetch("2024-01-01T00", "2024-01-01T00") == []


@responses.activate
def test_gives_up_after_max_retries(settings):
    for _ in range(settings.max_retries):
        responses.get(URL, status=500)
    with pytest.raises(EIAError, match="after 3 attempts"):
        make_client(settings).fetch("2024-01-01T00", "2024-01-01T00")


@responses.activate
def test_bad_key_fails_fast_and_key_is_masked(settings):
    responses.get(URL, status=403, body="invalid api_key=SECRET-TEST-KEY")
    client = make_client(settings)
    with pytest.raises(EIAError) as err:
        client.fetch("2024-01-01T00", "2024-01-01T00")
    assert client.request_count == 1            # no pointless retries
    assert "SECRET-TEST-KEY" not in str(err.value)


def test_mask_key():
    assert mask_key("url?api_key=abc123&x=1", "abc123") == "url?api_key=***&x=1"


@responses.activate
def test_request_has_expected_facets(settings):
    responses.get(URL, json=page([], 0))
    make_client(settings).fetch("2024-01-01T00", "2024-01-31T23")
    url = responses.calls[0].request.url
    for part in ["frequency=hourly", "facets%5Brespondent%5D%5B%5D=PJM", "facets%5Btype%5D%5B%5D=DF", "length=5000"]:
        assert part in url
