"""Transaction-bound v1 content receipts for customer fixture odds."""

from __future__ import annotations


def fingerprint(cur, release_id: str) -> tuple[int, str, str]:
    cur.execute(
        "select row_count, content_sha256, source_sha256 "
        "from operations.fixture_odds_fingerprint(%s::uuid)",
        (release_id,),
    )
    rows, content, source = cur.fetchone()
    return int(rows), str(content), str(source)


def require_matching_receipt(cur, release_id: str) -> tuple[int, str]:
    """A no-op may reuse a validated write; it may not invent its baseline."""
    cur.execute(
        "select row_count, content_sha256 from public.fixture_delivery_odds_receipts "
        "where release_id = %s::uuid order by id desc limit 1",
        (release_id,),
    )
    receipt = cur.fetchone()
    if receipt is None:
        raise RuntimeError("fixture odds content receipt missing; new publication required")
    rows, content, _ = fingerprint(cur, release_id)
    if int(receipt[0]) != rows or receipt[1] != content:
        raise RuntimeError("fixture odds content changed after its receipt; new publication required")
    return rows, content


def record_receipt(
    cur, release_id: str, *, kind: str, source_ref: str, rows_written: int,
) -> tuple[int, str]:
    """Call inside the actual publication/reconciliation write transaction."""
    if kind not in ("publication", "reconciliation") or not source_ref or rows_written < 0:
        raise ValueError("invalid fixture odds receipt")
    rows, content, source = fingerprint(cur, release_id)
    cur.execute(
        "select odds_rows, metadata->'delivery_components'->'odds'->>'rows' "
        "from public.fixture_delivery_releases where id = %s::uuid",
        (release_id,),
    )
    release = cur.fetchone()
    if release is None or release[0] is None or int(release[0]) != rows or (
        release[1] is not None and int(release[1]) != rows
    ):
        raise RuntimeError("fixture odds release count differs from receipt projection")
    cur.execute(
        "insert into public.fixture_delivery_odds_receipts "
        "(release_id, version, kind, row_count, content_sha256, source_sha256, "
        "source_ref, source_watermark, rows_written, write_txid) "
        "select %s::uuid, 1, %s, %s, %s, %s, %s, "
        "max(source_last_updated_at), %s, txid_current() "
        "from public.fixture_delivery_odds where release_id = %s::uuid",
        (release_id, kind, rows, content, source, source_ref, rows_written, release_id),
    )
    return rows, content
