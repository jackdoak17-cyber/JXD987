import logging
import os
import time
from typing import Dict, Iterator, List, Optional
from urllib.parse import parse_qsl, urlparse

import requests


class SportMonksError(Exception):
    def __init__(self, message: str, status_code: Optional[int] = None, response_text: Optional[str] = None) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.response_text = response_text


class SportMonksClient:
    """
    Minimal SportMonks v3 football client with pagination and retry logic.
    """

    def __init__(
        self,
        api_token: Optional[str] = None,
        base_url: str = "https://api.sportmonks.com/v3/football/",
        timeout: int = 20,
        max_retries: int = 5,
    ) -> None:
        self.log = logging.getLogger(__name__)
        self.api_token = api_token or os.environ.get("SPORTMONKS_API_TOKEN")
        if not self.api_token:
            raise SportMonksError("SPORTMONKS_API_TOKEN is required")
        self.base_url = base_url.rstrip("/") + "/"
        self.timeout = max(1, int(os.environ.get("SPORTMONKS_TIMEOUT_SECONDS", str(timeout))))
        self.max_retries = max(1, int(os.environ.get("SPORTMONKS_MAX_RETRIES", str(max_retries))))
        self.rate_limit_retries = max(
            1,
            int(os.environ.get("SM_RATE_LIMIT_RETRIES", str(self.max_retries))),
        )
        self.rate_limit_sleep_base = max(0.0, float(os.environ.get("SM_RATE_LIMIT_SLEEP_BASE", "1")))
        self.rate_limit_sleep_max = max(
            self.rate_limit_sleep_base,
            float(os.environ.get("SM_RATE_LIMIT_SLEEP_MAX", "60")),
        )
        self.stats: Dict[str, object] = {
            "total_calls": 0,
            "total_time_seconds": 0.0,
            "by_endpoint": {},
            "rate_limit_hits": 0,
            "rate_limit_retries": 0,
        }

    def _record_stats(self, endpoint: str, elapsed: float) -> None:
        self.stats["total_calls"] = int(self.stats.get("total_calls", 0)) + 1
        self.stats["total_time_seconds"] = float(self.stats.get("total_time_seconds", 0.0)) + float(elapsed)
        by_endpoint = self.stats.get("by_endpoint")
        if not isinstance(by_endpoint, dict):
            by_endpoint = {}
            self.stats["by_endpoint"] = by_endpoint
        by_endpoint[endpoint] = int(by_endpoint.get(endpoint, 0)) + 1

    def _retry_after_seconds(self, resp: requests.Response) -> Optional[float]:
        retry_after = resp.headers.get("Retry-After") or resp.headers.get("retry-after")
        if retry_after:
            try:
                return float(retry_after)
            except ValueError:
                return None
        reset = (
            resp.headers.get("X-RateLimit-Reset")
            or resp.headers.get("x-ratelimit-reset")
            or resp.headers.get("RateLimit-Reset")
        )
        if reset:
            try:
                reset_val = float(reset)
            except ValueError:
                return None
            now = time.time()
            if reset_val > now:
                return max(0.0, reset_val - now)
            if reset_val > 0 and reset_val < 3600:
                return reset_val
        return None

    def request(self, method: str, endpoint: str, params: Optional[Dict[str, object]] = None) -> Dict:
        url = self.base_url + endpoint.lstrip("/")
        params = dict(params or {})
        params.setdefault("api_token", self.api_token)
        attempt = 0
        backoff = 1.0
        while True:
            attempt += 1
            try:
                start = time.time()
                resp = requests.request(method, url, params=params, timeout=self.timeout)
                elapsed = time.time() - start
                self._record_stats(endpoint, elapsed)
            except Exception as exc:
                if attempt >= self.max_retries:
                    raise SportMonksError(f"Request failed after retries: {exc}") from exc
                time.sleep(backoff)
                backoff *= 2
                continue

            if resp.status_code == 200:
                try:
                    return resp.json()
                except Exception as exc:
                    raise SportMonksError(
                        f"Invalid JSON from SportMonks: {exc}",
                        status_code=resp.status_code,
                        response_text=resp.text,
                    ) from exc

            if resp.status_code == 429:
                self.stats["rate_limit_hits"] = int(self.stats.get("rate_limit_hits", 0)) + 1
                if attempt >= self.rate_limit_retries:
                    raise SportMonksError(
                        f"SportMonks request failed 429: {resp.text}",
                        status_code=resp.status_code,
                        response_text=resp.text,
                    )
                retry_after = self._retry_after_seconds(resp)
                sleep_for = retry_after if retry_after is not None else min(backoff, self.rate_limit_sleep_max)
                self.stats["rate_limit_retries"] = int(self.stats.get("rate_limit_retries", 0)) + 1
                self.log.warning(
                    "Rate limited on %s (attempt %s/%s). Sleeping %.1fs.",
                    endpoint,
                    attempt,
                    self.rate_limit_retries,
                    sleep_for,
                )
                time.sleep(max(0.0, sleep_for))
                backoff = min(backoff * 2, self.rate_limit_sleep_max)
                continue

            if 500 <= resp.status_code < 600:
                if attempt >= self.max_retries:
                    raise SportMonksError(
                        f"SportMonks request failed {resp.status_code}: {resp.text}",
                        status_code=resp.status_code,
                        response_text=resp.text,
                    )
                time.sleep(backoff)
                backoff = min(backoff * 2, 16)
                continue

            raise SportMonksError(
                f"SportMonks request failed {resp.status_code}: {resp.text}",
                status_code=resp.status_code,
                response_text=resp.text,
            )

    def fetch_collection(
        self,
        endpoint: str,
        params: Optional[Dict[str, object]] = None,
        includes: Optional[List[str]] = None,
        per_page: int = 50,
        completion: Optional[Dict] = None,
    ) -> Iterator[Dict]:
        """
        Yield rows across all pages. Works with standard v3 pagination (pagination or meta.pagination).
        """
        base_params = dict(params or {})
        if includes:
            base_params["include"] = ";".join(includes)
        base_params.setdefault("per_page", per_page)
        current_endpoint = endpoint
        page = 1
        request_params = dict(base_params)
        seen_targets = set()
        seen_unpaginated_ids: set[str] = set()
        seen_complete_ids: set[int] = set()
        declared_total_rows = None
        declared_total_pages = None
        if completion is not None:
            completion.update(complete=False, page_count=0, rows=0)
            if base_params.get("cursor") or str(base_params.get("page", 1)) != "1":
                raise SportMonksError("Complete fixture retrieval must begin at page one")

        def finished() -> None:
            if completion is not None:
                completion["complete"] = True

        while True:
            if "cursor" not in request_params:
                request_params.setdefault("page", page)
            target_key = (current_endpoint, tuple(sorted((str(k), str(v)) for k, v in request_params.items())))
            if target_key in seen_targets:
                if completion is not None:
                    raise SportMonksError("Fixture source pagination repeated a target before completion")
                self.log.warning("Stopping repeated SportMonks pagination target %s", current_endpoint)
                return
            seen_targets.add(target_key)
            payload = self.request("GET", current_endpoint, params=request_params)
            if completion is not None:
                completion["page_count"] += 1
                if completion["page_count"] > 400:
                    raise SportMonksError("Fixture source pagination exceeded its bounded page budget")
                if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
                    raise SportMonksError("Fixture source collection did not return an explicit data list")
            rows = []
            if isinstance(payload, dict):
                if isinstance(payload.get("data"), list):
                    rows = payload["data"]
                elif isinstance(payload.get("data"), dict):
                    rows = [payload["data"]]
            pagination = None
            if isinstance(payload, dict):
                pagination = payload.get("pagination") or (payload.get("meta") or {}).get("pagination")

            if completion is not None:
                if not isinstance(pagination, dict) or not pagination:
                    raise SportMonksError("Fixture source pagination completion metadata is missing")
                def page_number(value, label, *, minimum=1):
                    if isinstance(value, bool) or not str(value).isdigit() or int(value) < minimum:
                        raise SportMonksError(f"Fixture source pagination has invalid {label}")
                    return int(value)

                current_page = page_number(pagination.get("current_page", pagination.get("page", page)), "current page")
                requested_page = page_number(request_params.get("page", page), "requested page")
                if current_page != requested_page:
                    raise SportMonksError("Fixture source pagination returned a different page from the request")
                pagination = dict(pagination, current_page=current_page)
                has_more = pagination.get("has_more")
                if has_more is not None and type(has_more) is not bool:
                    raise SportMonksError("Fixture source pagination has invalid terminal evidence")
                total_pages = pagination.get("total_pages")
                if total_pages is not None:
                    total_pages = page_number(total_pages, "page total", minimum=0 if not rows else 1)
                    if total_pages < current_page and not (total_pages == 0 and current_page == 1 and not rows):
                        raise SportMonksError("Fixture source pagination current page exceeds its total")
                    if declared_total_pages is not None and total_pages != declared_total_pages:
                        raise SportMonksError("Fixture source pagination page total changed during retrieval")
                    declared_total_pages = total_pages
                    pagination["total_pages"] = total_pages
                next_value = pagination.get("next_page")
                next_cursor = pagination.get("next_cursor")
                next_number = None
                if next_value:
                    if isinstance(next_value, str) and next_value.startswith(("http://", "https://")):
                        next_query = dict(parse_qsl(urlparse(next_value).query, keep_blank_values=True))
                        if next_query.get("page"):
                            next_number = page_number(next_query["page"], "next page")
                        elif not next_query.get("cursor"):
                            raise SportMonksError("Fixture source pagination next URL lacks a page or cursor")
                    else:
                        next_number = page_number(next_value, "next page")
                if next_number is not None and next_number != current_page + 1:
                    raise SportMonksError("Fixture source pagination skipped or repeated a page")
                advertised_more = bool(next_value or next_cursor or (total_pages is not None and current_page < total_pages))
                if has_more is False and advertised_more:
                    raise SportMonksError("Fixture source pagination contradicts its terminal marker")
                if has_more is True and total_pages is not None and current_page >= total_pages:
                    raise SportMonksError("Fixture source pagination exceeds its declared final page")
                if has_more is None and not advertised_more and total_pages is None:
                    raise SportMonksError("Fixture source pagination has no terminal or next-page evidence")
                if not rows and (has_more is True or advertised_more):
                    raise SportMonksError("Fixture source pagination ended before its advertised next page")
                for count_key in ("count",):
                    if pagination.get(count_key) is not None and page_number(pagination[count_key], "row count", minimum=0) != len(rows):
                        raise SportMonksError("Fixture source pagination row count disagrees with its data")
                for total_key in ("total", "total_records"):
                    if pagination.get(total_key) is not None:
                        total = page_number(pagination[total_key], "row total", minimum=0)
                        if declared_total_rows is not None and total != declared_total_rows:
                            raise SportMonksError("Fixture source pagination row total changed during retrieval")
                        declared_total_rows = total
                accumulated = completion["rows"] + len(rows)
                terminal = has_more is not True and not advertised_more
                if declared_total_rows is not None and (accumulated > declared_total_rows or (terminal and accumulated != declared_total_rows)):
                    raise SportMonksError("Fixture source pagination did not return its declared row total")
                for row in rows:
                    fixture_id = row.get("id") if isinstance(row, dict) else None
                    if type(fixture_id) is not int or fixture_id <= 0 or fixture_id in seen_complete_ids:
                        raise SportMonksError("Fixture source pagination has invalid or repeated fixture IDs")
                    seen_complete_ids.add(fixture_id)
                completion["rows"] += len(rows)
            if not rows:
                finished()
                return

            # A few SportMonks collection endpoints (notably teams/seasons)
            # ignore `per_page` and return the complete collection without
            # pagination metadata. Treat an oversized unpaginated response as
            # complete instead of repeatedly incrementing `page` forever.
            if not pagination:
                row_ids = [
                    str(row.get("id"))
                    for row in rows
                    if isinstance(row, dict) and row.get("id") is not None
                ]
                if row_ids and all(row_id in seen_unpaginated_ids for row_id in row_ids):
                    self.log.warning("Stopping repeated unpaginated SportMonks response for %s", current_endpoint)
                    return
                for row in rows:
                    yield row
                seen_unpaginated_ids.update(row_ids)
                if len(rows) > per_page:
                    finished()
                    return
            else:
                for row in rows:
                    yield row

            if pagination:
                current_page = pagination.get("current_page") or pagination.get("page") or page
                total_pages = pagination.get("total_pages")
                has_more = pagination.get("has_more")
                next_cursor = pagination.get("next_cursor")
                next_page_val = pagination.get("next_page")

                # SportMonks switches from page pagination to cursor pagination
                # after 20,000 rows. Follow the provider cursor instead of
                # incrementing page until the API returns a 400.
                cursor_or_url = next_cursor or next_page_val
                if cursor_or_url:
                    if isinstance(cursor_or_url, str) and cursor_or_url.startswith(("http://", "https://")):
                        parsed = urlparse(cursor_or_url)
                        base_path = urlparse(self.base_url).path.rstrip("/")
                        next_path = parsed.path
                        if base_path and next_path.startswith(base_path):
                            next_path = next_path[len(base_path) :]
                        current_endpoint = next_path.lstrip("/") or current_endpoint
                        request_params = {
                            key: value
                            for key, value in parse_qsl(parsed.query, keep_blank_values=True)
                            if key != "api_token"
                        }
                        page = int(request_params.get("page") or current_page)
                        continue
                    if next_cursor:
                        current_endpoint = endpoint
                        request_params = dict(base_params)
                        request_params.pop("page", None)
                        request_params["cursor"] = str(next_cursor)
                        page = int(current_page)
                        continue
                try:
                    next_page_int = int(next_page_val) if next_page_val is not None else None
                except Exception:
                    next_page_int = None

                if next_page_int and next_page_int > current_page:
                    page = next_page_int
                    request_params = dict(base_params)
                    request_params["page"] = page
                    continue
                if total_pages and current_page < total_pages:
                    page = current_page + 1
                    request_params = dict(base_params)
                    request_params["page"] = page
                    continue
                if has_more:
                    page = current_page + 1
                    request_params = dict(base_params)
                    request_params["page"] = page
                    continue
                finished()
                return

            if len(rows) < per_page:
                finished()
                return
            page += 1
            request_params = dict(base_params)
            request_params["page"] = page

    def fetch_single(self, endpoint: str, params: Optional[Dict[str, object]] = None, includes: Optional[List[str]] = None) -> Dict:
        payload = self.request("GET", endpoint, params={**(params or {}), **({"include": ",".join(includes)} if includes else {})})
        if isinstance(payload, dict) and isinstance(payload.get("data"), dict):
            return payload["data"]
        return payload
