"""
OnePlan authentication — API key or Databricks secret scope.
"""
import os
import logging

logger = logging.getLogger(__name__)


class OnePlanAuth:
    def __init__(self, api_key: str | None = None, secret_scope: str | None = None, secret_key: str = "oneplan-api-key"):
        """
        Resolve API key from (in priority order):
          1. Explicit api_key argument
          2. Databricks secret scope  (when running inside a cluster)
          3. ONEPLAN_API_KEY environment variable
        """
        self.api_key = (
            api_key
            or self._from_databricks_secret(secret_scope, secret_key)
            or os.environ.get("ONEPLAN_API_KEY")
        )
        if not self.api_key:
            raise ValueError(
                "No OnePlan API key found. Set ONEPLAN_API_KEY env var, "
                "pass api_key=, or configure a Databricks secret scope."
            )
        logger.info("OnePlan auth initialised.")

    def _from_databricks_secret(self, scope: str | None, key: str) -> str | None:
        if not scope:
            return None
        try:
            from databricks.sdk.runtime import dbutils  # noqa: PLC0415
            return dbutils.secrets.get(scope=scope, key=key)
        except Exception:
            return None

    @property
    def headers(self) -> dict:
        return {
            "Authorization": f"Bearer {self.api_key}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
