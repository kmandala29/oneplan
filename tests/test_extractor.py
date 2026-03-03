"""
Unit tests for the OnePlan extractor (no real API calls — fully mocked).
Run with: pytest tests/
"""
import pytest
from unittest.mock import MagicMock, patch, call
from datetime import datetime, timezone

from oneplan_ingestion.auth import OnePlanAuth
from oneplan_ingestion.extractor import OnePlanExtractor


@pytest.fixture
def auth():
    a = MagicMock(spec=OnePlanAuth)
    a.headers = {"Authorization": "Bearer test-key"}
    return a


@pytest.fixture
def extractor(auth):
    return OnePlanExtractor(base_url="https://test.oneplan.ai", auth=auth, page_size=2)


def _mock_response(value: list, next_link: str | None = None, count: int | None = None) -> MagicMock:
    body = {"value": value}
    if next_link:
        body["@odata.nextLink"] = next_link
    if count is not None:
        body["@odata.count"] = count
    resp = MagicMock()
    resp.json.return_value = body
    resp.raise_for_status = MagicMock()
    return resp


class TestOnePlanExtractor:

    def test_single_page(self, extractor):
        records = [{"PlanId": 1, "PlanName": "Alpha"}, {"PlanId": 2, "PlanName": "Beta"}]
        with patch.object(extractor.session, "get", return_value=_mock_response(records, count=2)):
            pages = list(extractor.extract_table("/odata/Plans"))

        assert len(pages) == 1
        assert len(pages[0]) == 2
        assert pages[0][0]["PlanId"] == 1
        assert "_ingested_at" in pages[0][0]

    def test_pagination_follows_next_link(self, extractor):
        page1 = _mock_response(
            [{"PlanId": 1}],
            next_link="https://test.oneplan.ai/odata/Plans?$skip=2",
            count=2,
        )
        page2 = _mock_response([{"PlanId": 2}])

        with patch.object(extractor.session, "get", side_effect=[page1, page2]):
            pages = list(extractor.extract_table("/odata/Plans"))

        assert len(pages) == 2
        assert pages[0][0]["PlanId"] == 1
        assert pages[1][0]["PlanId"] == 2

    def test_incremental_filter_applied(self, extractor):
        last_run = datetime(2025, 1, 1, tzinfo=timezone.utc)
        with patch.object(extractor.session, "get", return_value=_mock_response([])) as mock_get:
            list(extractor.extract_table("/odata/Plans", incremental_field="ModifiedDate", last_run=last_run))
            call_kwargs = mock_get.call_args[1]
            assert "ModifiedDate gt 2025-01-01" in call_kwargs["params"]["$filter"]

    def test_empty_response_stops_iteration(self, extractor):
        with patch.object(extractor.session, "get", return_value=_mock_response([])):
            pages = list(extractor.extract_table("/odata/Plans"))
        assert pages == []
