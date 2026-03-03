"""
OnePlan OData extractor with pagination, retries, and metadata discovery.
"""
import logging
from datetime import datetime, timezone
from typing import Iterator

import requests
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from .auth import OnePlanAuth

logger = logging.getLogger(__name__)


class OnePlanExtractor:
    def __init__(self, base_url: str, auth: OnePlanAuth, page_size: int = 500, max_retries: int = 3):
        self.base_url = base_url.rstrip("/")
        self.auth = auth
        self.page_size = page_size
        self.max_retries = max_retries
        self.session = requests.Session()
        self.session.headers.update(auth.headers)

    # ------------------------------------------------------------------
    # Metadata
    # ------------------------------------------------------------------

    def list_tables(self) -> list[str]:
        """Discover all available OData entity sets from $metadata."""
        import xml.etree.ElementTree as ET
        url = f"{self.base_url}/odata/$metadata"
        resp = self.session.get(url, timeout=30)
        resp.raise_for_status()
        root = ET.fromstring(resp.text)
        ns = {"edm": "http://docs.oasis-open.org/odata/ns/edm"}
        entity_sets = [
            es.attrib["Name"]
            for es in root.iter("{http://docs.oasis-open.org/odata/ns/edmx}EntitySet")
        ]
        logger.info(f"Discovered {len(entity_sets)} OData tables.")
        return entity_sets

    # ------------------------------------------------------------------
    # Extraction
    # ------------------------------------------------------------------

    def extract_table(
        self,
        odata_path: str,
        incremental_field: str | None = None,
        last_run: datetime | None = None,
        select_fields: list[str] | None = None,
    ) -> Iterator[list[dict]]:
        """
        Yield pages of records from an OData endpoint.

        Args:
            odata_path:        e.g. /odata/Plans
            incremental_field: field name used for delta filter (e.g. ModifiedDate)
            last_run:          only fetch records modified after this timestamp
            select_fields:     limit columns returned ($select)
        """
        url = f"{self.base_url}{odata_path}"
        params: dict = {"$top": self.page_size, "$count": "true"}

        if select_fields:
            params["$select"] = ",".join(select_fields)

        if incremental_field and last_run:
            ts = last_run.strftime("%Y-%m-%dT%H:%M:%SZ")
            params["$filter"] = f"{incremental_field} gt {ts}"
            logger.info(f"Incremental load: {incremental_field} > {ts}")

        page = 0
        total = None

        while url:
            data = self._get_with_retry(url, params if page == 0 else None)
            records = data.get("value", [])

            if total is None:
                total = data.get("@odata.count", "?")
                logger.info(f"Total records to fetch: {total}")

            if not records:
                break

            # Stamp ingestion time
            ingested_at = datetime.now(timezone.utc).isoformat()
            for r in records:
                r["_ingested_at"] = ingested_at

            page += 1
            logger.info(f"Page {page}: fetched {len(records)} records")
            yield records

            # Follow OData nextLink for next page
            url = data.get("@odata.nextLink")

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=2, min=2, max=30),
        retry=retry_if_exception_type(requests.exceptions.RequestException),
        reraise=True,
    )
    def _get_with_retry(self, url: str, params: dict | None) -> dict:
        resp = self.session.get(url, params=params, timeout=60)
        resp.raise_for_status()
        return resp.json()
