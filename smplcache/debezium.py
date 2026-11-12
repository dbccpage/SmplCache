# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""
Debezium and PostgreSQL logical replication (pgoutput / wal2json) WAL adapter
and transaction/schema-evolution stream harness for SmplCache.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from copy import copy, deepcopy
from decimal import Decimal, InvalidOperation
import json
import re
from typing import Any, Callable, Iterable, Mapping, Sequence, TypeVar

from smplcache.join import (
    JoinAuxState,
    JoinCacheManager,
    MultiTableJoinShape,
    certify_join_event,
    process_join_event,
)
from smplcache.normal_forms import SortedMultisetExtremumCache
from smplcache.topk import TopKCache
from smplcache.setops import SetCache, SetOperationShape, certify_set_event
from smplcache.smplcache import (
    AggregateCache,
    Certificate,
    Decision,
    DecisionKind,
    QueryShape,
    WriteEvent,
    _values_equal,
    certify_event,
    normalize_relation,
    process_event,
)

DEBEZIUM_UNAVAILABLE_VALUE = "__debezium_unavailable_value"
WAL2JSON_UNAVAILABLE_VALUE = "__toast_unchanged__"

_DDL_TABLE_RE = re.compile(
    r"\b(?:ALTER|DROP|TRUNCATE|CREATE)\s+TABLE\s+(?:IF\s+EXISTS\s+)?([A-Za-z0-9_.\"]+)",
    re.IGNORECASE,
)

_NON_UNIQUE_DEFAULT_EVENT_IDS: frozenset[str] = frozenset(
    {
        "unknown",
        "debezium_evt",
        "wal2json",
        "ddl",
        "malformed_payload",
        "malformed_wal2json_v1",
        "wal_0_0",
        "tx_boundary",
    }
)


def parse_postgres_lsn(lsn: str | int | None) -> int | None:
    """
    Parse a PostgreSQL WAL Log Sequence Number (`"X/Y"` hex format), an integer
    LSN offset, or a `"seq:N"` sequence clock into a comparable non-negative
    64-bit integer. Returns `None` if `lsn` cannot be parsed as a valid LSN.
    """
    if lsn is None or isinstance(lsn, bool):
        return None
    if isinstance(lsn, int):
        return lsn if lsn >= 0 else None
    s = str(lsn).strip()
    if not s:
        return None
    if "/" in s:
        parts = s.split("/")
        if len(parts) != 2:
            return None
        high_s, low_s = parts[0].strip(), parts[1].strip()
        if not high_s or not low_s:
            return None
        try:
            high = int(high_s, 16)
            low = int(low_s, 16)
        except ValueError:
            return None
        if high < 0 or low < 0 or high > 0xFFFFFFFF or low > 0xFFFFFFFF:
            return None
        return (high << 32) | low
    if s.lower().startswith("seq:"):
        seq_part = s[4:].strip()
        if seq_part.isdigit():
            return int(seq_part)
        return None
    if s.isdigit():
        return int(s)
    return None


def is_lsn_at_or_below_watermark(
    candidate_lsn: str | int | None,
    watermark_lsn: str | int | None,
) -> bool:
    """
    Return `True` if both `candidate_lsn` and `watermark_lsn` represent valid
    comparable LSNs in the same format family and `candidate_lsn <= watermark_lsn`.
    """
    if (
        candidate_lsn is None
        or watermark_lsn is None
        or isinstance(candidate_lsn, bool)
        or isinstance(watermark_lsn, bool)
    ):
        return False
    c_str = str(candidate_lsn).strip()
    w_str = str(watermark_lsn).strip()
    if not c_str or not w_str:
        return False
    if c_str == w_str:
        return True
    c_has_slash = "/" in c_str
    w_has_slash = "/" in w_str
    c_is_seq = c_str.lower().startswith("seq:")
    w_is_seq = w_str.lower().startswith("seq:")
    if c_has_slash != w_has_slash or c_is_seq != w_is_seq:
        return False
    c_int = parse_postgres_lsn(candidate_lsn)
    w_int = parse_postgres_lsn(watermark_lsn)
    if c_int is None or w_int is None:
        return False
    return c_int <= w_int


def _clean_ident(raw: str) -> str:
    return raw.replace('"', "").strip()


def _extract_debezium_schema_types(
    schema_block: Mapping[str, Any] | None,
) -> dict[str, str]:
    """
    Extract `{col_name: logical_or_field_type}` from a Debezium envelope's
    `schema` section when present.
    """
    if not isinstance(schema_block, Mapping):
        return {}
    fields = schema_block.get("fields")
    if not isinstance(fields, Sequence):
        return {}

    col_types: dict[str, str] = {}
    for top_field in fields:
        if not isinstance(top_field, Mapping):
            continue
        if top_field.get("field") in ("before", "after"):
            nested_fields = top_field.get("fields")
            if isinstance(nested_fields, Sequence):
                for nf in nested_fields:
                    if not isinstance(nf, Mapping):
                        continue
                    c_name = str(nf.get("field", "")).lower()
                    if not c_name:
                        continue
                    logical_name = str(nf.get("name", "")).lower()
                    f_type = str(nf.get("type", "")).lower()
                    col_types[c_name] = (
                        f"{f_type}:{logical_name}" if logical_name else f_type
                    )
    return col_types


def _coerce_wal_value(
    col_name: str,
    val: Any,
    col_type: str | None,
    numeric_cols_set: frozenset[str],
) -> Any:
    if val is None:
        return None
    c_type = (col_type or "").lower()
    is_float_type = "decimal" not in c_type and any(
        tok in c_type for tok in ("float", "double", "real")
    )
    is_decimal_type = (
        any(
            tok in c_type
            for tok in (
                "decimal",
                "numeric",
                "money",
            )
        )
        or col_name in numeric_cols_set
    )
    is_int_type = (
        any(
            tok in c_type
            for tok in (
                "int2",
                "int4",
                "int8",
                "int16",
                "int32",
                "int64",
                "integer",
                "bigint",
                "smallint",
            )
        )
        and not is_decimal_type
    )

    if isinstance(val, Mapping) and "value" in val and "scale" in val:
        # Debezium VariableScaleDecimal / precise struct representation
        raw_v = val.get("value")
        scale = val.get("scale", 0)
        try:
            unscaled = Decimal(str(raw_v))
            if not unscaled.is_finite():
                return val
            parts = unscaled.as_tuple()
            return Decimal((parts.sign, parts.digits, int(parts.exponent) - int(scale)))
        except (ValueError, InvalidOperation, TypeError):
            return val

    if isinstance(val, str):
        if is_float_type:
            try:
                return float(val)
            except ValueError:
                return val
        if is_decimal_type:
            try:
                return Decimal(val)
            except InvalidOperation:
                return val
        if is_int_type:
            try:
                return int(val)
            except ValueError:
                return val
    # Keep JSON floats as floats: converting them to Decimal would conceal
    # lost precision from the certifier for numeric and float database columns.
    return val


def _extract_row_and_toast(
    raw_row: Mapping[str, Any] | None,
    col_types: Mapping[str, str],
    toast_placeholders: frozenset[str],
    numeric_cols_set: frozenset[str],
) -> tuple[dict[str, Any], set[str]]:
    if not isinstance(raw_row, Mapping):
        return {}, set()
    clean_row: dict[str, Any] = {}
    unavail: set[str] = set()
    for k, v in raw_row.items():
        col = str(k).lower()
        if isinstance(v, str) and v in toast_placeholders:
            unavail.add(col)
            continue
        if isinstance(v, Mapping) and v.get("__debezium_unavailable") is True:
            unavail.add(col)
            continue
        clean_row[col] = _coerce_wal_value(col, v, col_types.get(col), numeric_cols_set)
    return clean_row, unavail


@dataclass(frozen=True)
class WalParsedRecord:
    """
    Normalized representation of a single WAL or Debezium record, which may be
    a transaction boundary (`BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`,
    `ROLLBACK_TO_SAVEPOINT`, `RELEASE_SAVEPOINT`), a `SCHEMA_CHANGE`,
    or a `DATA` event (`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`).
    """

    record_kind: str  # "BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "ROLLBACK_TO_SAVEPOINT", "RELEASE_SAVEPOINT", "DATA", "SCHEMA_CHANGE"
    tx_id: str | None = None
    expected_event_count: int | None = None
    event: WriteEvent | None = None
    relation: str = ""
    column_types: dict[str, str] = field(default_factory=dict)
    lsn: str | None = None
    savepoint_name: str | None = None


def parse_wal_record(
    payload: Mapping[str, Any],
    *,
    toast_placeholder: str = DEBEZIUM_UNAVAILABLE_VALUE,
    numeric_cols: Iterable[str] = (),
    complete_relations: Iterable[str] = (),
) -> WalParsedRecord:
    """
    Parse a Debezium envelope/payload or a PostgreSQL `wal2json` v1 / v2 / `pgoutput`
    message into a `WalParsedRecord`.
    """
    if not isinstance(payload, Mapping):
        evt = WriteEvent(
            relation="*",
            event_id="malformed_payload",
            explicit_operation="SCHEMA_CHANGE",
            schema_change=True,
            boundary_clock="malformed_payload",
        )
        return WalParsedRecord(
            record_kind="SCHEMA_CHANGE",
            event=evt,
            relation="*",
            lsn="malformed_payload",
        )

    toast_placeholders = frozenset(
        {toast_placeholder, DEBEZIUM_UNAVAILABLE_VALUE, WAL2JSON_UNAVAILABLE_VALUE}
    )
    numeric_cols_set = frozenset(str(c).lower() for c in numeric_cols)

    schema_block = (
        payload.get("schema")
        if isinstance(payload.get("schema"), Mapping)
        and isinstance(payload.get("payload"), Mapping)
        else None
    )
    body: Mapping[str, Any] = (
        payload["payload"] if isinstance(payload.get("payload"), Mapping) else payload
    )

    col_types = _extract_debezium_schema_types(schema_block)

    # 0. Savepoint boundaries across Debezium / wal2json / generic transaction messages
    if "op" not in body:
        raw_marker = str(
            body.get("status") or body.get("action") or body.get("kind") or ""
        ).upper()
        raw_sp = (
            body.get("savepoint")
            if body.get("savepoint") is not None
            else (
                body.get("savepoint_name")
                if body.get("savepoint_name") is not None
                else (
                    body.get("sp") if body.get("sp") is not None else body.get("name")
                )
            )
        )
        sp_name = (
            str(raw_sp).strip()
            if raw_sp is not None and str(raw_sp).strip() != ""
            else None
        )
        raw_tx = (
            body.get("id")
            if body.get("id") is not None
            else (
                body.get("xid")
                if body.get("xid") is not None
                else (
                    body.get("txId")
                    if body.get("txId") is not None
                    else body.get("tx_id")
                )
            )
        )
        sp_tx_id = str(raw_tx) if raw_tx is not None else None
        raw_sp_lsn = body.get("lsn", body.get("nextlsn", body.get("ts_ms", sp_tx_id)))
        sp_lsn = str(raw_sp_lsn) if raw_sp_lsn is not None else None

        if raw_marker in ("SAVEPOINT", "SP"):
            return WalParsedRecord(
                record_kind="SAVEPOINT",
                tx_id=sp_tx_id,
                lsn=sp_lsn,
                savepoint_name=sp_name,
            )
        if raw_marker in (
            "ROLLBACK_TO_SAVEPOINT",
            "ROLLBACK TO SAVEPOINT",
            "RB_SP",
        ) or (
            raw_marker in ("ROLLBACK", "R", "ABORT")
            and body.get("savepoint") is not None
            and str(body.get("savepoint")).strip() != ""
        ):
            return WalParsedRecord(
                record_kind="ROLLBACK_TO_SAVEPOINT",
                tx_id=sp_tx_id,
                lsn=sp_lsn,
                savepoint_name=sp_name,
            )
        if raw_marker in (
            "RELEASE_SAVEPOINT",
            "RELEASE SAVEPOINT",
            "REL_SP",
        ):
            return WalParsedRecord(
                record_kind="RELEASE_SAVEPOINT",
                tx_id=sp_tx_id,
                lsn=sp_lsn,
                savepoint_name=sp_name,
            )

    # 0b. PostgreSQL wal2json v1 single change object (`kind`: "insert"|"update"|"delete")
    if (
        "kind" in body
        and "op" not in body
        and any(k in body for k in ("columnnames", "oldkeys", "oldvalues"))
    ):
        raw_xid = (
            body.get("xid")
            if body.get("xid") is not None
            else (
                body.get("txId") if body.get("txId") is not None else body.get("tx_id")
            )
        )
        xid_v1 = str(raw_xid) if raw_xid is not None else None
        raw_explicit_lsn = body.get("nextlsn", body.get("lsn"))
        explicit_lsn_v1 = (
            str(raw_explicit_lsn)
            if raw_explicit_lsn is not None and str(raw_explicit_lsn) != ""
            else None
        )
        def_lsn = explicit_lsn_v1 or xid_v1
        try:
            evt_v1 = _decode_wal2json_v1_change(
                dict(body),
                int(body.get("idx", 0)),
                default_lsn=def_lsn,
                replica_identity_full=bool(body.get("replica_identity_full", False)),
                complete_relations=complete_relations,
                numeric_cols=numeric_cols,
            )
        except ValueError:
            raw_tbl = str(body.get("table", "")).strip() or "*"
            bad_lsn = def_lsn or "malformed_wal2json_v1"
            bad_evt = WriteEvent(
                relation=raw_tbl,
                event_id=bad_lsn,
                explicit_operation="SCHEMA_CHANGE",
                schema_change=True,
                boundary_clock=bad_lsn,
            )
            return WalParsedRecord(
                record_kind="SCHEMA_CHANGE",
                tx_id=xid_v1,
                event=bad_evt,
                relation=normalize_relation(raw_tbl) or "*",
                lsn=explicit_lsn_v1,
            )
        v1_col_types: dict[str, str] = {}
        if isinstance(body.get("columnnames"), list) and isinstance(
            body.get("columntypes"), list
        ):
            for cn, ct in zip(body["columnnames"], body["columntypes"]):
                if isinstance(cn, str) and isinstance(ct, str) and cn and ct:
                    v1_col_types[cn.lower()] = ct.lower()
        return WalParsedRecord(
            record_kind="DATA",
            tx_id=xid_v1,
            event=evt_v1,
            relation=normalize_relation(evt_v1.relation),
            column_types=v1_col_types,
            lsn=explicit_lsn_v1,
        )

    # 1. Debezium Transaction Metadata Topic (`status`: "BEGIN" | "END" | "ROLLBACK" | "ABORT")
    tx_status = str(body.get("status", "")).upper()
    if (
        tx_status in ("BEGIN", "END", "COMMIT", "ROLLBACK", "ABORT")
        and "op" not in body
    ):
        tx_id = str(body.get("id")) if body.get("id") is not None else None
        raw_tx_lsn = body.get("lsn", body.get("ts_ms"))
        tx_lsn = (
            str(raw_tx_lsn)
            if raw_tx_lsn is not None and str(raw_tx_lsn) != ""
            else None
        )
        evt_cnt_raw = body.get("event_count")
        evt_cnt = int(evt_cnt_raw) if isinstance(evt_cnt_raw, int) else None
        if tx_status == "BEGIN":
            return WalParsedRecord(record_kind="BEGIN", tx_id=tx_id, lsn=tx_lsn)
        if tx_status in ("END", "COMMIT"):
            return WalParsedRecord(
                record_kind="COMMIT",
                tx_id=tx_id,
                expected_event_count=evt_cnt,
                lsn=tx_lsn,
            )
        return WalParsedRecord(record_kind="ROLLBACK", tx_id=tx_id, lsn=tx_lsn)

    # 2. PostgreSQL wal2json v2 format (`action`: "B"|"C"|"R"|"I"|"U"|"D"|"T"|"M")
    if "action" in body and "op" not in body:
        action = str(body.get("action", "")).upper()
        xid = (
            str(body.get("xid"))
            if body.get("xid") is not None
            else (str(body.get("txId")) if body.get("txId") is not None else None)
        )
        raw_v2_lsn = body.get("lsn", body.get("nextlsn"))
        explicit_v2_lsn = (
            str(raw_v2_lsn)
            if raw_v2_lsn is not None and str(raw_v2_lsn) != ""
            else None
        )
        lsn = explicit_v2_lsn or "wal2json"
        tbl_schema = str(body.get("schema", "")).strip()
        tbl_name = str(body.get("table", "")).strip()
        full_rel = (
            f"{tbl_schema}.{tbl_name}" if tbl_schema and tbl_name else (tbl_name or "*")
        )

        if action in ("B", "BEGIN"):
            return WalParsedRecord(record_kind="BEGIN", tx_id=xid, lsn=explicit_v2_lsn)
        if action in ("C", "COMMIT"):
            evt_cnt_raw = body.get("event_count")
            evt_cnt = int(evt_cnt_raw) if isinstance(evt_cnt_raw, int) else None
            return WalParsedRecord(
                record_kind="COMMIT",
                tx_id=xid,
                expected_event_count=evt_cnt,
                lsn=explicit_v2_lsn,
            )
        if action in ("R", "ROLLBACK", "ABORT"):
            return WalParsedRecord(
                record_kind="ROLLBACK", tx_id=xid, lsn=explicit_v2_lsn
            )

        if action == "M":
            prefix = str(body.get("prefix", "")).lower()
            content = str(body.get("content", ""))
            m_rel = full_rel
            if m_rel == "*":
                match = _DDL_TABLE_RE.search(content)
                if match:
                    m_rel = _clean_ident(match.group(1))
            evt = WriteEvent(
                relation=m_rel,
                event_id=lsn,
                explicit_operation="SCHEMA_CHANGE",
                schema_change=True,
                boundary_clock=lsn,
            )
            return WalParsedRecord(
                record_kind="SCHEMA_CHANGE",
                tx_id=xid,
                event=evt,
                relation=normalize_relation(m_rel) or "*",
                lsn=explicit_v2_lsn,
            )

        if action == "T":
            evt = WriteEvent(
                relation=full_rel,
                event_id=lsn,
                explicit_operation="TRUNCATE",
                boundary_clock=lsn,
            )
            return WalParsedRecord(
                record_kind="DATA",
                tx_id=xid,
                event=evt,
                relation=normalize_relation(full_rel),
                lsn=explicit_v2_lsn,
            )

        w_old: dict[str, Any] = {}
        w_new: dict[str, Any] = {}
        w_unavail: set[str] = set()
        w_col_types: dict[str, str] = {}

        columns_list = body.get("columns")
        if isinstance(columns_list, Sequence):
            for col_entry in columns_list:
                if not isinstance(col_entry, Mapping):
                    continue
                c_name = str(col_entry.get("name", "")).lower()
                if not c_name:
                    continue
                c_type = str(col_entry.get("type", "")).lower()
                if c_type:
                    w_col_types[c_name] = c_type
                is_toast = bool(
                    col_entry.get("toast") or col_entry.get("unchanged_toast")
                )
                raw_val = col_entry.get("value")
                if (
                    is_toast
                    or "value" not in col_entry
                    or (isinstance(raw_val, str) and raw_val in toast_placeholders)
                ):
                    w_unavail.add(c_name)
                else:
                    w_new[c_name] = _coerce_wal_value(
                        c_name, raw_val, c_type, numeric_cols_set
                    )

        identity_list = body.get("identity")
        if isinstance(identity_list, Sequence):
            for id_entry in identity_list:
                if not isinstance(id_entry, Mapping):
                    continue
                c_name = str(id_entry.get("name", "")).lower()
                if not c_name:
                    continue
                c_type = str(id_entry.get("type", "")).lower()
                if c_type and c_name not in w_col_types:
                    w_col_types[c_name] = c_type
                is_toast = bool(
                    id_entry.get("toast") or id_entry.get("unchanged_toast")
                )
                raw_val = id_entry.get("value")
                if (
                    is_toast
                    or "value" not in id_entry
                    or (isinstance(raw_val, str) and raw_val in toast_placeholders)
                ):
                    w_unavail.add(c_name)
                else:
                    w_old[c_name] = _coerce_wal_value(
                        c_name, raw_val, c_type, numeric_cols_set
                    )

        if action == "I":
            exp_op = "INSERT"
            w_old = {}
        elif action == "D":
            exp_op = "DELETE"
            w_new = {}
        elif action == "U":
            exp_op = "UPDATE"
        else:
            exp_op = "SCHEMA_CHANGE"

        evt = WriteEvent(
            relation=full_rel,
            old=w_old,
            new=w_new,
            event_id=lsn,
            explicit_operation=exp_op,
            unavailable_cols=w_unavail,
            schema_change=(exp_op == "SCHEMA_CHANGE"),
            boundary_clock=lsn,
        )
        return WalParsedRecord(
            record_kind="SCHEMA_CHANGE" if exp_op == "SCHEMA_CHANGE" else "DATA",
            tx_id=xid,
            event=evt,
            relation=normalize_relation(full_rel),
            column_types=w_col_types,
            lsn=explicit_v2_lsn,
        )

    # 3. Explicit Debezium DDL / Schema Change event (`ddl` or `tableChanges`)
    if "ddl" in body or "tableChanges" in body or body.get("type") == "SCHEMA_CHANGE":
        raw_src = body.get("source")
        source: Mapping[str, Any] = raw_src if isinstance(raw_src, Mapping) else {}
        tbl = str(source.get("table", "")).strip()
        sch = str(source.get("schema", "")).strip()
        if (
            not tbl
            and isinstance(body.get("tableChanges"), Sequence)
            and body["tableChanges"]
        ):
            first_tc = body["tableChanges"][0]
            if isinstance(first_tc, Mapping):
                tbl = _clean_ident(str(first_tc.get("id", "")))
        if not tbl and isinstance(body.get("ddl"), str):
            match = _DDL_TABLE_RE.search(body["ddl"])
            if match:
                tbl = _clean_ident(match.group(1))
        full_rel = f"{sch}.{tbl}" if sch and tbl and "." not in tbl else (tbl or "*")
        raw_ddl_lsn = source.get("lsn", body.get("lsn", body.get("ts_ms")))
        ddl_lsn = (
            str(raw_ddl_lsn)
            if raw_ddl_lsn is not None and str(raw_ddl_lsn) != ""
            else None
        )
        lsn = ddl_lsn or "ddl"
        tx_id = str(source.get("txId")) if source.get("txId") is not None else None
        evt = WriteEvent(
            relation=full_rel,
            event_id=lsn,
            explicit_operation="SCHEMA_CHANGE",
            schema_change=True,
            boundary_clock=lsn,
        )
        return WalParsedRecord(
            record_kind="SCHEMA_CHANGE",
            tx_id=tx_id,
            event=evt,
            relation=normalize_relation(full_rel) or "*",
            lsn=ddl_lsn,
        )

    # 4. Standard Debezium Change Event (`op`: "c"|"r"|"u"|"d"|"t"|"m")
    op_code = str(body.get("op", "")).lower()
    raw_source = body.get("source")
    source = raw_source if isinstance(raw_source, Mapping) else {}
    raw_tx = body.get("transaction")
    tx_block: Mapping[str, Any] = raw_tx if isinstance(raw_tx, Mapping) else {}
    tx_id = (
        str(tx_block.get("id"))
        if tx_block.get("id") is not None
        else (str(source.get("txId")) if source.get("txId") is not None else None)
    )
    tbl_schema = str(source.get("schema", "")).strip()
    tbl_name = str(source.get("table", body.get("relation", ""))).strip()
    full_rel = (
        f"{tbl_schema}.{tbl_name}"
        if tbl_schema and tbl_name and "." not in tbl_name
        else (tbl_name or "*")
    )
    event_id = str(
        source.get("lsn")
        or tx_block.get("id")
        or body.get("ts_ms")
        or body.get("event_id")
        or "debezium_evt"
    )
    raw_src_lsn = (
        source.get("lsn")
        or source.get("commit_lsn")
        or source.get("change_lsn")
        or body.get("lsn")
    )
    rec_lsn = (
        str(raw_src_lsn) if raw_src_lsn is not None and str(raw_src_lsn) != "" else None
    )
    lsn_val = str(raw_src_lsn or tx_block.get("id") or event_id)

    if op_code == "t":
        evt = WriteEvent(
            relation=full_rel,
            event_id=event_id,
            explicit_operation="TRUNCATE",
            boundary_clock=lsn_val,
        )
        return WalParsedRecord(
            record_kind="DATA",
            tx_id=tx_id,
            event=evt,
            relation=normalize_relation(full_rel),
            column_types=col_types,
            lsn=rec_lsn,
        )

    if op_code == "m":
        raw_msg = body.get("message")
        msg_block: Mapping[str, Any] = raw_msg if isinstance(raw_msg, Mapping) else {}
        content = str(msg_block.get("content", ""))
        m_rel = full_rel
        if m_rel == "*":
            match = _DDL_TABLE_RE.search(content)
            if match:
                m_rel = _clean_ident(match.group(1))
        evt = WriteEvent(
            relation=m_rel,
            event_id=event_id,
            explicit_operation="SCHEMA_CHANGE",
            schema_change=True,
            boundary_clock=lsn_val,
        )
        return WalParsedRecord(
            record_kind="SCHEMA_CHANGE",
            tx_id=tx_id,
            event=evt,
            relation=normalize_relation(m_rel) or "*",
            lsn=rec_lsn,
        )

    before_raw = body.get("before")
    after_raw = body.get("after")
    old_row, unavail_old = _extract_row_and_toast(
        before_raw if isinstance(before_raw, Mapping) else None,
        col_types,
        toast_placeholders,
        numeric_cols_set,
    )
    new_row, unavail_new = _extract_row_and_toast(
        after_raw if isinstance(after_raw, Mapping) else None,
        col_types,
        toast_placeholders,
        numeric_cols_set,
    )
    unavail_all = unavail_old | unavail_new

    if op_code in ("c", "r"):
        exp_op = "INSERT"
    elif op_code == "d":
        exp_op = "DELETE"
    elif op_code == "u":
        exp_op = "UPDATE"
    else:
        exp_op = "SCHEMA_CHANGE"

    evt = WriteEvent(
        relation=full_rel,
        old=old_row,
        new=new_row,
        event_id=event_id,
        explicit_operation=exp_op,
        unavailable_cols=unavail_all,
        schema_change=(exp_op == "SCHEMA_CHANGE"),
        boundary_clock=lsn_val,
    )
    return WalParsedRecord(
        record_kind="SCHEMA_CHANGE" if exp_op == "SCHEMA_CHANGE" else "DATA",
        tx_id=tx_id,
        event=evt,
        relation=normalize_relation(full_rel),
        column_types=col_types,
        lsn=rec_lsn,
    )


def adapt_wal_payload(
    payload: Mapping[str, Any],
    *,
    toast_placeholder: str = DEBEZIUM_UNAVAILABLE_VALUE,
    numeric_cols: Iterable[str] = (),
    complete_relations: Iterable[str] = (),
) -> WriteEvent:
    """
    Convert a single Debezium or PostgreSQL `wal2json` / `pgoutput` payload into
    a `WriteEvent`.
    """
    rec = parse_wal_record(
        payload,
        toast_placeholder=toast_placeholder,
        numeric_cols=numeric_cols,
        complete_relations=complete_relations,
    )
    if rec.event is not None:
        return rec.event
    b_clock = str(rec.lsn or rec.tx_id or rec.record_kind)
    return WriteEvent(
        relation="*",
        event_id=str(rec.tx_id or rec.record_kind),
        explicit_operation=rec.record_kind,
        boundary_clock=b_clock,
    )


CacheTarget = (
    AggregateCache
    | SortedMultisetExtremumCache
    | JoinCacheManager
    | TopKCache
    | SetCache
)
_CacheT = TypeVar(
    "_CacheT",
    AggregateCache,
    SortedMultisetExtremumCache,
    JoinCacheManager,
    TopKCache,
    SetCache,
)
InvalidateCallback = Callable[[], Any]


def _valid_uncacheable_reason(reason: Any) -> str | None:
    """A refusal reason fit for a checkpoint: absent, or a non-empty name.

    Checked when writing as well as when restoring, so no checkpoint is
    written that cannot be restored.
    """
    if reason is not None and (type(reason) is not str or not reason):
        raise ValueError("checkpoint uncacheable reason invalid")
    return reason


def _checkpoint_uncacheable_reason(cache_state: Mapping[str, Any]) -> str | None:
    return _valid_uncacheable_reason(cache_state.get("uncacheable_reason"))


def _serialize_aggregate_cache(c: AggregateCache) -> dict[str, Any]:
    from smplcache.store_adapter import _encode_typed_item, _serialize_cache_values

    result = {
        "type": "AggregateCache",
        "values": _serialize_cache_values(c.values),
        "_group_state": [
            {
                "k": _encode_typed_item(k),
                "s": str(state[0]) if isinstance(state[0], Decimal) else state[0],
                "nnc": state[1],
                "rc": state[2],
            }
            for k, state in c._group_state.items()
        ],
        "_from_rows": bool(c._from_rows),
    }
    if _valid_uncacheable_reason(c.uncacheable_reason) is not None:
        # Restored with the empty state, so a refused query stays refused.
        result["uncacheable_reason"] = c.uncacheable_reason
    if c._feature_identity is not None:
        result["feature_identity"] = c._feature_identity
        result["distinct_refcounts"] = [
            {
                "k": _encode_typed_item(group),
                "counts": [
                    {"v": _encode_typed_item(value), "n": count}
                    for value, count in counts.items()
                ],
            }
            for group, counts in c._distinct_counts.items()
        ]
    return result


def _serialize_extremum_cache(c: SortedMultisetExtremumCache) -> dict[str, Any]:
    from smplcache.store_adapter import _encode_typed_item, _serialize_cache_values

    return {
        "type": "SortedMultisetExtremumCache",
        "agg_fn": c.agg_fn,
        "max_window_per_group": c.max_window_per_group,
        "values": _serialize_cache_values(c.values),
        "_windows": [
            {
                "k": _encode_typed_item(k),
                "items": [_encode_typed_item(item) for item in items],
            }
            for k, items in c._windows.items()
        ],
        "_group_counts": [
            {"k": _encode_typed_item(k), "cnt": cnt}
            for k, cnt in c._group_counts.items()
        ],
        "_truncated_groups": [_encode_typed_item(k) for k in c._truncated_groups],
        "_truncation_bound": [
            {
                "k": _encode_typed_item(k),
                "b": _encode_typed_item(b),
            }
            for k, b in c._truncation_bound.items()
        ],
        "is_invalidated": bool(c.is_invalidated),
        "_from_rows": bool(c._from_rows),
        **(
            {"uncacheable_reason": c.uncacheable_reason}
            if _valid_uncacheable_reason(c.uncacheable_reason) is not None
            else {}
        ),
    }


def _serialize_join_aux_state(aux: JoinAuxState) -> dict[str, Any]:
    from smplcache.store_adapter import _encode_typed_item

    return {
        "type": "JoinAuxState",
        "primary_keys": dict(aux.primary_keys),
        "table_rows": [
            {
                "rel": rel,
                "rows": [
                    {"pk": _encode_typed_item(pk), "row": _encode_typed_item(dict(row))}
                    for pk, row in rows.items()
                ],
            }
            for rel, rows in aux.table_rows.items()
        ],
        "fk_index": [
            {
                "child_rel": child_rel,
                "fk_col": fk_col,
                "buckets": [
                    {
                        "fk": _encode_typed_item(fk),
                        "pks": [_encode_typed_item(pk) for pk in pks],
                    }
                    for fk, pks in bks.items()
                ],
            }
            for (child_rel, fk_col), bks in aux.fk_index.items()
        ],
        "evicted_pks": [
            {"rel": rel, "pks": [_encode_typed_item(pk) for pk in pks]}
            for rel, pks in aux.evicted_pks.items()
        ],
        "evicted_fk_buckets": [
            {
                "child_rel": child_rel,
                "fk_col": fk_col,
                "fks": [_encode_typed_item(fk) for fk in fks],
            }
            for (child_rel, fk_col), fks in aux.evicted_fk_buckets.items()
        ],
        "tombstone_overflowed": bool(aux.tombstone_overflowed),
        "is_invalidated": bool(aux.is_invalidated),
    }


def _serialize_join_cache_manager(m: JoinCacheManager) -> dict[str, Any]:
    from smplcache.membership import membership_identity

    return {
        "type": "JoinCacheManager",
        **(
            {"membership_identity": membership_identity(m.shape)}
            if m.shape.membership is not None
            else {}
        ),
        "cache": _serialize_aggregate_cache(m.cache),
        "aux_state": _serialize_join_aux_state(m.aux_state),
    }


@dataclass
class WalStreamProcessor:
    """
    Stateful WAL stream processor enforcing transaction boundaries (`BEGIN`,
    `COMMIT`/`END`, `ROLLBACK`/`ABORT`, `SAVEPOINT`, `ROLLBACK_TO_SAVEPOINT`,
    `RELEASE_SAVEPOINT`), decoding `wal2json` v1/v2 and Debezium envelopes, and
    detecting mid-stream schema evolution (both explicit DDL messages and
    implicit column-set / column-type drift) across single-table `QueryShape`
    (`AggregateCache` and `SortedMultisetExtremumCache`) and multi-table
    `MultiTableJoinShape` (`AggregateCache` + `JoinAuxState` or `JoinCacheManager`).
    """

    shape: QueryShape | MultiTableJoinShape | SetOperationShape
    aux_state: JoinAuxState | None = None
    toast_placeholder: str = DEBEZIUM_UNAVAILABLE_VALUE
    numeric_cols: frozenset[str] = field(default_factory=frozenset)
    complete_relations: frozenset[str] = field(default_factory=frozenset)
    strict_transactions: bool = False
    watermark_lsn: str | None = None
    watermark_store: Any | None = None
    stream_id: str = "default"
    is_invalidated: bool = field(default=False, init=False)
    last_boundary_clock: str | None = field(default=None, init=False)
    _sequence_clock: int = field(default=0, init=False)
    _active_tx_id: str | None = field(default=None, init=False)
    _tx_buffer: list[WalParsedRecord] = field(default_factory=list, init=False)
    _savepoints: list[tuple[str, int]] = field(default_factory=list, init=False)
    _known_table_types: dict[str, dict[str, str]] = field(
        default_factory=dict, init=False
    )
    _known_table_cols: dict[str, frozenset[str]] = field(
        default_factory=dict, init=False
    )
    _committed_tx_ids: set[str] = field(default_factory=set, init=False)
    _committed_event_ids: set[str] = field(default_factory=set, init=False)

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "numeric_cols",
            frozenset(str(c).lower() for c in self.numeric_cols),
        )
        object.__setattr__(
            self,
            "complete_relations",
            frozenset(
                normalize_relation(str(r))
                for r in self.complete_relations
                if str(r).strip()
            ),
        )
        if (
            self.watermark_lsn is None
            and self.watermark_store is not None
            and hasattr(self.watermark_store, "get_watermark")
        ):
            stored_wm = self.watermark_store.get_watermark(self.stream_id)
            if stored_wm is not None and str(stored_wm).strip():
                self.watermark_lsn = str(stored_wm).strip()
                self.last_boundary_clock = self.watermark_lsn
        elif self.watermark_lsn is not None and str(self.watermark_lsn).strip():
            self.watermark_lsn = str(self.watermark_lsn).strip()
            self.last_boundary_clock = self.watermark_lsn
            if self.watermark_store is not None and hasattr(
                self.watermark_store, "set_watermark"
            ):
                self.watermark_store.set_watermark(self.watermark_lsn, self.stream_id)

    @property
    def boundary_clock(self) -> str | None:
        return self.last_boundary_clock

    def _persist_watermark(self, candidate_lsn: str | None) -> None:
        if candidate_lsn is None:
            return
        c_str = str(candidate_lsn).strip()
        if not c_str or c_str.lower().startswith("seq:"):
            return
        if parse_postgres_lsn(c_str) is None:
            return
        if self.watermark_lsn is not None and is_lsn_at_or_below_watermark(
            c_str, self.watermark_lsn
        ):
            return
        self.watermark_lsn = c_str
        if self.watermark_store is not None and hasattr(
            self.watermark_store, "set_watermark"
        ):
            self.watermark_store.set_watermark(self.watermark_lsn, self.stream_id)

    def checkpoint_state(
        self, cache: CacheTarget | JoinAuxState | None = None
    ) -> dict[str, Any]:
        """
        Export durable processor checkpoint state (committed watermark LSN,
        committed transaction/event IDs, observed schema metadata, and cache state).
        Uncommitted in-flight transactions are excluded so that crash recovery
        discards partial uncommitted transactions.
        """
        cache_state: dict[str, Any] | None = None
        target = cache if cache is not None else self.aux_state
        if target is not None:
            if isinstance(target, JoinCacheManager):
                cache_state = _serialize_join_cache_manager(target)
            elif isinstance(target, AggregateCache):
                cache_state = _serialize_aggregate_cache(target)
            elif isinstance(target, SortedMultisetExtremumCache):
                cache_state = _serialize_extremum_cache(target)
            elif isinstance(target, (TopKCache, SetCache)):
                cache_state = target.checkpoint_state()
            elif isinstance(target, JoinAuxState):
                if target.shape.membership is not None:
                    raise ValueError("membership_checkpoint_requires_manager")
                cache_state = _serialize_join_aux_state(target)

        return {
            "stream_id": self.stream_id,
            "watermark_lsn": self.watermark_lsn,
            "last_boundary_clock": self.last_boundary_clock,
            "is_invalidated": self.is_invalidated,
            "committed_tx_ids": sorted(self._committed_tx_ids),
            "committed_event_ids": sorted(self._committed_event_ids),
            "known_table_types": {
                k: dict(v) for k, v in self._known_table_types.items()
            },
            "known_table_cols": {
                k: sorted(v) for k, v in self._known_table_cols.items()
            },
            "cache_state": cache_state,
        }

    def restore_checkpoint(
        self, state: Mapping[str, Any], target_cache: Any = None
    ) -> Any:
        """Decode privately; foreign identity or a failed decode publishes nothing."""
        if isinstance(self.shape, SetOperationShape):
            if (
                not isinstance(target_cache, SetCache)
                or target_cache.shape != self.shape
            ):
                raise ValueError("set_checkpoint_requires_matching_runtime")
            if not isinstance(state.get("cache_state"), Mapping):
                raise ValueError("set_checkpoint_incomplete_state")
        if (
            isinstance(self.shape, MultiTableJoinShape)
            and self.shape.membership is not None
        ):
            if (
                not isinstance(target_cache, JoinCacheManager)
                or target_cache.shape != self.shape
            ):
                raise ValueError("membership_checkpoint_requires_matching_manager")
            if not isinstance(state.get("cache_state"), Mapping):
                raise ValueError("membership_checkpoint_incomplete_state")
        raw_cache = state.get("cache_state")
        if isinstance(raw_cache, Mapping) and raw_cache.get("type") == "SetCache":
            if not isinstance(target_cache, SetCache):
                raise ValueError("set_checkpoint_requires_matching_runtime")
        if isinstance(raw_cache, Mapping) and "membership_identity" in raw_cache:
            if (
                not isinstance(target_cache, JoinCacheManager)
                or target_cache.shape.membership is None
            ):
                raise ValueError("membership_checkpoint_identity_mismatch")
        if state.get("stream_id", self.stream_id) != self.stream_id:
            raise ValueError("checkpoint stream identity mismatch")
        staged = copy(self)
        for name, value in self.__dict__.items():
            if isinstance(value, (dict, list, set)) or name == "aux_state":
                setattr(staged, name, deepcopy(value))
        staged_target = deepcopy(target_cache)
        staged._restore_checkpoint(state, staged_target)
        if target_cache is not None:
            target_cache.__dict__.update(staged_target.__dict__)
            if isinstance(target_cache, JoinCacheManager):
                staged.aux_state = target_cache.aux_state
            elif isinstance(target_cache, JoinAuxState):
                staged.aux_state = target_cache
        self.__dict__.update(staged.__dict__)
        return target_cache

    def _restore_checkpoint(
        self, state: Mapping[str, Any], target_cache: Any = None
    ) -> Any:
        """
        Restore processor state from a `checkpoint_state()` dictionary and
        discard any uncommitted in-flight transaction buffers or savepoints.
        If watermark diverged from authoritative store, refuses state revival.
        """
        snap_wm = state.get("watermark_lsn")
        auth_wm = (
            self.watermark_store.get_watermark(self.stream_id)
            if self.watermark_store is not None
            and hasattr(self.watermark_store, "get_watermark")
            else None
        )
        if auth_wm is None and self.watermark_lsn is not None:
            auth_wm = self.watermark_lsn

        snap_str = (
            str(snap_wm).strip()
            if snap_wm is not None and str(snap_wm).strip()
            else None
        )
        auth_str = (
            str(auth_wm).strip()
            if auth_wm is not None and str(auth_wm).strip()
            else None
        )
        if auth_str is not None and snap_str != auth_str:
            # Refuse state revival: watermarks diverged!
            self.is_invalidated = True
            if self.aux_state is not None:
                self.aux_state.is_invalidated = True
            if target_cache is not None:
                if isinstance(target_cache, JoinCacheManager):
                    target_cache.cache.values.clear()
                    target_cache.cache._group_state.clear()
                    target_cache.cache._from_rows = False
                    target_cache.aux_state.is_invalidated = True
                    target_cache.aux_state.table_rows.clear()
                    target_cache.aux_state.fk_index.clear()
                elif isinstance(target_cache, SortedMultisetExtremumCache):
                    target_cache.values.clear()
                    target_cache._windows.clear()
                    target_cache._group_counts.clear()
                    target_cache.is_invalidated = True
                    target_cache._from_rows = False
                elif isinstance(target_cache, (TopKCache, SetCache)):
                    target_cache.invalidate()
                elif isinstance(target_cache, AggregateCache):
                    target_cache.values.clear()
                    target_cache._group_state.clear()
                    target_cache._distinct_counts.clear()
                    target_cache._from_rows = False
                elif isinstance(target_cache, JoinAuxState):
                    target_cache.is_invalidated = True
                    target_cache.table_rows.clear()
                    target_cache.fk_index.clear()
            return target_cache

        cache_state = state.get("cache_state")
        if isinstance(target_cache, TopKCache) and not isinstance(cache_state, Mapping):
            raise ValueError("checkpoint topk evidence missing")
        if (
            isinstance(target_cache, AggregateCache)
            and target_cache._feature_identity is not None
            and not isinstance(cache_state, Mapping)
        ):
            raise ValueError("checkpoint stateful evidence missing")
        if target_cache is not None and isinstance(cache_state, Mapping):
            if cache_state.get("type") != type(target_cache).__name__:
                raise ValueError("checkpoint cache type mismatch")
        if "stream_id" in state and state["stream_id"] is not None:
            self.stream_id = str(state["stream_id"])
        wm = state.get("watermark_lsn")
        self.watermark_lsn = (
            str(wm).strip() if wm is not None and str(wm).strip() else None
        )
        lbc = state.get("last_boundary_clock")
        self.last_boundary_clock = (
            str(lbc).strip()
            if lbc is not None and str(lbc).strip()
            else self.watermark_lsn
        )
        if "is_invalidated" in state:
            self.is_invalidated = bool(state["is_invalidated"])
        raw_tx_ids = state.get("committed_tx_ids")
        if isinstance(raw_tx_ids, Iterable) and not isinstance(
            raw_tx_ids, (str, bytes)
        ):
            self._committed_tx_ids = {str(x) for x in raw_tx_ids if x is not None}
        raw_evt_ids = state.get("committed_event_ids")
        if isinstance(raw_evt_ids, Iterable) and not isinstance(
            raw_evt_ids, (str, bytes)
        ):
            self._committed_event_ids = {str(x) for x in raw_evt_ids if x is not None}
        raw_types = state.get("known_table_types")
        if isinstance(raw_types, Mapping):
            self._known_table_types = {
                str(k): {str(ck): str(cv) for ck, cv in v.items()}
                for k, v in raw_types.items()
                if isinstance(v, Mapping)
            }
        raw_cols = state.get("known_table_cols")
        if isinstance(raw_cols, Mapping):
            self._known_table_cols = {
                str(k): frozenset(str(c) for c in v)
                for k, v in raw_cols.items()
                if isinstance(v, Iterable) and not isinstance(v, (str, bytes))
            }
        self._active_tx_id = None
        self._tx_buffer.clear()
        self._savepoints.clear()
        cache_state = state.get("cache_state")
        if target_cache is not None and isinstance(cache_state, Mapping):
            from smplcache.store_adapter import (
                _decode_typed_item,
                _deserialize_cache_values,
            )

            if isinstance(target_cache, SetCache):
                if target_cache.shape != self.shape:
                    raise ValueError("set_checkpoint_requires_matching_runtime")
                target_cache.restore_checkpoint(cache_state)
            elif isinstance(target_cache, TopKCache):
                from smplcache.context import semantic_identity

                if (
                    not isinstance(self.shape, QueryShape)
                    or semantic_identity(self.shape) != target_cache._identity
                ):
                    raise ValueError("checkpoint topk processor identity mismatch")
                target_cache.restore_checkpoint(cache_state)
            elif isinstance(target_cache, AggregateCache):
                feature_identity = cache_state.get("feature_identity")
                if feature_identity != target_cache._feature_identity:
                    raise ValueError("checkpoint stateful shape identity mismatch")
                if feature_identity is not None:
                    if not isinstance(self.shape, QueryShape):
                        raise ValueError("checkpoint stateful shape type mismatch")
                    from smplcache.context import semantic_identity

                    if feature_identity != semantic_identity(self.shape):
                        raise ValueError(
                            "checkpoint stateful processor identity mismatch"
                        )
                    if (
                        not {"distinct_refcounts", "_group_state", "values"}
                        <= cache_state.keys()
                        or type(cache_state.get("_from_rows")) is not bool
                    ):
                        raise ValueError("checkpoint stateful evidence missing")
                    groups_seen = set()
                    for entry in cache_state.get("_group_state", []):
                        group = _decode_typed_item(entry["k"])
                        if group in groups_seen:
                            raise ValueError("checkpoint duplicate aggregate group")
                        groups_seen.add(group)
                        n, r = entry.get("nnc"), entry.get("rc")
                        if type(n) is not int or type(r) is not int or not 0 <= n <= r:
                            raise ValueError("checkpoint stateful counts invalid")
                    if (
                        cache_state["_from_rows"]
                        and not self.shape.group_cols
                        and groups_seen != {()}
                    ):
                        raise ValueError("checkpoint global aggregate missing")
                if "values" in cache_state:
                    target_cache.values = _deserialize_cache_values(
                        cache_state["values"]
                    )
                if "_group_state" in cache_state:
                    target_cache._group_state = {
                        _decode_typed_item(entry["k"]): (
                            (
                                Decimal(str(entry["s"]))
                                if entry.get("s") is not None
                                else Decimal(0)
                            ),
                            int(entry["nnc"]),
                            int(entry["rc"]),
                        )
                        for entry in cache_state["_group_state"]
                    }
                if "_from_rows" in cache_state:
                    target_cache._from_rows = bool(cache_state["_from_rows"])
                target_cache.uncacheable_reason = _checkpoint_uncacheable_reason(
                    cache_state
                )
                if feature_identity is not None:
                    from smplcache.stateful_spec import exact_value_key

                    if not isinstance(self.shape, QueryShape):
                        raise ValueError("checkpoint stateful shape type mismatch")

                    counts_by_group: dict[Any, dict[tuple[str, Any], int]] = {}
                    for entry in cache_state["distinct_refcounts"]:
                        group = _decode_typed_item(entry["k"])
                        if group in counts_by_group:
                            raise ValueError("checkpoint duplicate distinct group")
                        counts: dict[tuple[str, Any], int] = {}
                        for record in entry["counts"]:
                            key = _decode_typed_item(record["v"])
                            count = record["n"]
                            if (
                                not isinstance(key, tuple)
                                or len(key) != 2
                                or type(count) is not int
                                or count <= 0
                                or key in counts
                            ):
                                raise ValueError("checkpoint distinct refcount invalid")
                            if (
                                exact_value_key(
                                    key[1], self.shape.distinct_text_profile
                                )
                                != key
                            ):
                                raise ValueError("checkpoint distinct value invalid")
                            counts[key] = count
                        counts_by_group[group] = counts
                    if not set(counts_by_group) <= set(target_cache._group_state):
                        raise ValueError("checkpoint unknown distinct group")
                    for group, (total, nonnull, _) in target_cache._group_state.items():
                        if not total.is_finite():
                            raise ValueError("checkpoint nonfinite aggregate state")
                        if target_cache._count_distinct and (
                            total != 0
                            or sum(counts_by_group.get(group, {}).values()) != nonnull
                        ):
                            raise ValueError("checkpoint distinct counts disagree")
                    if not target_cache._count_distinct and counts_by_group:
                        raise ValueError("checkpoint unexpected distinct counts")
                    target_cache._distinct_counts = counts_by_group
                    if not target_cache._from_rows and (
                        target_cache.values
                        or target_cache._group_state
                        or counts_by_group
                    ):
                        raise ValueError(
                            "checkpoint invalid aggregate retains evidence"
                        )
                    published = dict(target_cache.values)
                    target_cache.values.clear()
                    for group in list(target_cache._group_state):
                        target_cache._refresh_group_value(
                            group, self.shape.agg_fn, bool(self.shape.group_cols)
                        )
                    target_cache._apply_having()
                    if target_cache.values != published:
                        raise ValueError("checkpoint stateful result disagrees")

            elif isinstance(target_cache, SortedMultisetExtremumCache):
                if "values" in cache_state:
                    target_cache.values = _deserialize_cache_values(
                        cache_state["values"]
                    )
                if "_windows" in cache_state:
                    target_cache._windows = {
                        _decode_typed_item(w["k"]): [
                            (
                                _decode_typed_item(item)
                                if (isinstance(item, dict) and "t" in item)
                                else (
                                    Decimal(str(item["v"]))
                                    if (
                                        isinstance(item, dict)
                                        and item.get("v") is not None
                                    )
                                    else _decode_typed_item(item)
                                )
                            )
                            for item in w.get("items", [])
                        ]
                        for w in cache_state["_windows"]
                    }
                if "_group_counts" in cache_state:
                    target_cache._group_counts = {
                        _decode_typed_item(gc["k"]): int(gc["cnt"])
                        for gc in cache_state["_group_counts"]
                    }
                if "_truncated_groups" in cache_state:
                    target_cache._truncated_groups = {
                        _decode_typed_item(tg)
                        for tg in cache_state["_truncated_groups"]
                    }
                if "_truncation_bound" in cache_state:

                    def _decode_bound_val(val: Any) -> Any:
                        if isinstance(val, dict) and "t" in val:
                            return _decode_typed_item(val)
                        if val is None:
                            return None
                        try:
                            return Decimal(str(val))
                        except Exception:
                            return val

                    target_cache._truncation_bound = {
                        _decode_typed_item(tb["k"]): _decode_bound_val(tb.get("b"))
                        for tb in cache_state["_truncation_bound"]
                    }
                if "is_invalidated" in cache_state:
                    target_cache.is_invalidated = bool(cache_state["is_invalidated"])
                if "_from_rows" in cache_state:
                    target_cache._from_rows = bool(cache_state["_from_rows"])
                target_cache.uncacheable_reason = _checkpoint_uncacheable_reason(
                    cache_state
                )

            elif isinstance(target_cache, JoinAuxState):
                if "primary_keys" in cache_state:
                    target_cache.primary_keys = dict(cache_state["primary_keys"])
                if "table_rows" in cache_state:
                    target_cache.table_rows = {
                        entry["rel"]: {
                            _decode_typed_item(r["pk"]): dict(
                                _decode_typed_item(r["row"])
                            )
                            for r in entry["rows"]
                        }
                        for entry in cache_state["table_rows"]
                    }
                if "fk_index" in cache_state:
                    target_cache.fk_index = {
                        (entry["child_rel"], entry["fk_col"]): {
                            _decode_typed_item(b["fk"]): {
                                _decode_typed_item(pk) for pk in b["pks"]
                            }
                            for b in entry["buckets"]
                        }
                        for entry in cache_state["fk_index"]
                    }
                if "evicted_pks" in cache_state:
                    target_cache.evicted_pks = {
                        entry["rel"]: {_decode_typed_item(pk) for pk in entry["pks"]}
                        for entry in cache_state["evicted_pks"]
                    }
                if "evicted_fk_buckets" in cache_state:
                    target_cache.evicted_fk_buckets = {
                        (entry["child_rel"], entry["fk_col"]): {
                            _decode_typed_item(fk) for fk in entry["fks"]
                        }
                        for entry in cache_state["evicted_fk_buckets"]
                    }
                if "tombstone_overflowed" in cache_state:
                    target_cache.tombstone_overflowed = bool(
                        cache_state["tombstone_overflowed"]
                    )
                if "is_invalidated" in cache_state:
                    target_cache.is_invalidated = bool(cache_state["is_invalidated"])
                self.aux_state = target_cache

            elif isinstance(target_cache, JoinCacheManager):
                if target_cache.shape.membership is not None:
                    from smplcache.membership import restore_membership_manager

                    restore_membership_manager(target_cache, cache_state)
                    self.aux_state = target_cache.aux_state
                    cache_state = _serialize_join_cache_manager(target_cache)
                if "cache" in cache_state:
                    inner_cache = target_cache.cache
                    c_st = cache_state["cache"]
                    if "values" in c_st:
                        inner_cache.values = _deserialize_cache_values(c_st["values"])
                    if "_group_state" in c_st:
                        inner_cache._group_state = {
                            _decode_typed_item(entry["k"]): (
                                (
                                    Decimal(str(entry["s"]))
                                    if entry.get("s") is not None
                                    else Decimal(0)
                                ),
                                int(entry["nnc"]),
                                int(entry["rc"]),
                            )
                            for entry in c_st["_group_state"]
                        }
                    if "_from_rows" in c_st:
                        inner_cache._from_rows = bool(c_st["_from_rows"])
                    inner_cache.uncacheable_reason = _checkpoint_uncacheable_reason(
                        c_st
                    )
                if "aux_state" in cache_state:
                    inner_aux = target_cache.aux_state
                    a_st = cache_state["aux_state"]
                    if "primary_keys" in a_st:
                        inner_aux.primary_keys = dict(a_st["primary_keys"])
                    if "table_rows" in a_st:
                        inner_aux.table_rows = {
                            entry["rel"]: {
                                _decode_typed_item(r["pk"]): dict(
                                    _decode_typed_item(r["row"])
                                )
                                for r in entry["rows"]
                            }
                            for entry in a_st["table_rows"]
                        }
                    if "fk_index" in a_st:
                        inner_aux.fk_index = {
                            (entry["child_rel"], entry["fk_col"]): {
                                _decode_typed_item(b["fk"]): {
                                    _decode_typed_item(pk) for pk in b["pks"]
                                }
                                for b in entry["buckets"]
                            }
                            for entry in a_st["fk_index"]
                        }
                    if "evicted_pks" in a_st:
                        inner_aux.evicted_pks = {
                            entry["rel"]: {
                                _decode_typed_item(pk) for pk in entry["pks"]
                            }
                            for entry in a_st["evicted_pks"]
                        }
                    if "evicted_fk_buckets" in a_st:
                        inner_aux.evicted_fk_buckets = {
                            (entry["child_rel"], entry["fk_col"]): {
                                _decode_typed_item(fk) for fk in entry["fks"]
                            }
                            for entry in a_st["evicted_fk_buckets"]
                        }
                    if "tombstone_overflowed" in a_st:
                        inner_aux.tombstone_overflowed = bool(
                            a_st["tombstone_overflowed"]
                        )
                    if "is_invalidated" in a_st:
                        inner_aux.is_invalidated = bool(a_st["is_invalidated"])
                    self.aux_state = inner_aux

        if (
            self.watermark_lsn is not None
            and self.watermark_store is not None
            and hasattr(self.watermark_store, "set_watermark")
        ):
            self.watermark_store.set_watermark(self.watermark_lsn, self.stream_id)
        return target_cache

    def _advance_boundary_clock(self, candidate: str | None = None) -> str:
        self._sequence_clock += 1
        clock = (
            str(candidate)
            if candidate is not None and str(candidate)
            else f"seq:{self._sequence_clock}"
        )
        self.last_boundary_clock = clock
        return clock

    def _stamp_decision_clock(
        self, dec: Decision, clock: str | None = None
    ) -> Decision:
        eff_clock = clock or dec.certificate.boundary_clock or self.last_boundary_clock
        if eff_clock is not None:
            dec.certificate.boundary_clock = str(eff_clock)
            self.last_boundary_clock = str(eff_clock)
        return dec

    def _shape_relation_name(self) -> str:
        if isinstance(self.shape, MultiTableJoinShape):
            return self.shape.base_relation
        return self.shape.relation

    def _invoke_on_invalidate(
        self,
        cache: _CacheT,
        on_invalidate: InvalidateCallback | None,
    ) -> _CacheT:
        self.is_invalidated = True
        if isinstance(cache, JoinCacheManager):
            cache.aux_state.is_invalidated = True
            self.aux_state = cache.aux_state
        elif isinstance(cache, SortedMultisetExtremumCache):
            cache.is_invalidated = True
        elif isinstance(cache, (TopKCache, SetCache)):
            cache.invalidate()
        if self.aux_state is not None:
            self.aux_state.is_invalidated = True
        if on_invalidate is None:
            return cache
        rebuilt = on_invalidate()
        if rebuilt is None:
            self.is_invalidated = True
            if isinstance(cache, JoinCacheManager):
                cache.cache.values.clear()
                cache.aux_state.is_invalidated = True
                self.aux_state = cache.aux_state
            elif isinstance(cache, SortedMultisetExtremumCache):
                cache.values.clear()
                cache.is_invalidated = True
            elif isinstance(cache, AggregateCache):
                cache.values.clear()
                cache._group_state.clear()
                cache._distinct_counts.clear()
                cache._from_rows = False
            if self.aux_state is not None:
                self.aux_state.is_invalidated = True
            return cache
        if isinstance(cache, JoinCacheManager):
            if isinstance(rebuilt, JoinCacheManager):
                self.aux_state = rebuilt.aux_state
                if not rebuilt.aux_state.is_invalidated:
                    self.is_invalidated = False
                return rebuilt  # type: ignore[return-value]
            if isinstance(rebuilt, tuple) and len(rebuilt) == 2:
                cache.cache = rebuilt[0]
                cache.aux_state = rebuilt[1]
                self.aux_state = rebuilt[1]
                if not cache.aux_state.is_invalidated:
                    self.is_invalidated = False
                return cache
            if isinstance(rebuilt, Mapping):
                cache.rebuild(rebuilt)
                self.aux_state = cache.aux_state
                if not cache.aux_state.is_invalidated:
                    self.is_invalidated = False
                return cache
            self.aux_state = cache.aux_state
            if not cache.aux_state.is_invalidated:
                self.is_invalidated = False
            return cache

        if isinstance(cache, SetCache):
            if isinstance(rebuilt, SetCache):
                if rebuilt.shape != self.shape:
                    raise ValueError("set_shape_mismatch")
                self.is_invalidated = rebuilt.is_invalidated
                return rebuilt  # type: ignore[return-value]
            if isinstance(rebuilt, Mapping):
                cache.rebuild(rebuilt)
            self.is_invalidated = cache.is_invalidated
            return cache

        if isinstance(cache, (SortedMultisetExtremumCache, TopKCache)):
            expected_type = (
                TopKCache
                if isinstance(cache, TopKCache)
                else SortedMultisetExtremumCache
            )
            if isinstance(rebuilt, expected_type):
                if not rebuilt.is_invalidated:
                    self.is_invalidated = False
                return rebuilt  # type: ignore[return-value]
            if isinstance(rebuilt, Sequence) and not isinstance(
                rebuilt, (str, bytes, bytearray)
            ):
                cache.rebuild(rebuilt)
                if not cache.is_invalidated:
                    self.is_invalidated = False
                return cache
            if not cache.is_invalidated:
                self.is_invalidated = False
            return cache

        if isinstance(rebuilt, tuple) and len(rebuilt) == 2:
            self.aux_state = rebuilt[1]
            rebuilt_cache = rebuilt[0]
        else:
            rebuilt_cache = rebuilt
        if isinstance(self.shape, MultiTableJoinShape) and (
            self.aux_state is None or self.aux_state.is_invalidated
        ):
            return rebuilt_cache  # type: ignore[return-value]
        self.is_invalidated = False
        return rebuilt_cache  # type: ignore[return-value]

    def _certify_only(self, evt: WriteEvent) -> Decision:
        if isinstance(self.shape, SetOperationShape):
            return certify_set_event(self.shape, evt)
        if isinstance(self.shape, MultiTableJoinShape):
            return certify_join_event(self.shape, evt, self.aux_state)
        return certify_event(self.shape, evt)

    def _process_only(self, cache: CacheTarget, evt: WriteEvent) -> Decision:
        if isinstance(cache, SetCache):
            if cache.shape != self.shape:
                cache.invalidate()
                raise ValueError("set_shape_mismatch")
            return cache.process(evt)
        if isinstance(self.shape, SetOperationShape):
            raise ValueError("set_matching_runtime_required")
        if isinstance(cache, JoinCacheManager):
            if (
                cache.shape.membership is not None
                or (
                    isinstance(self.shape, MultiTableJoinShape)
                    and self.shape.membership is not None
                )
            ) and cache.shape != self.shape:
                cache.aux_state.is_invalidated = True
                raise ValueError("membership_shape_mismatch")
            dec = cache.process(evt)
            self.aux_state = cache.aux_state
            return dec
        if isinstance(cache, (SortedMultisetExtremumCache, TopKCache)):
            if isinstance(cache, TopKCache) and cache.shape != self.shape:
                cache.invalidate()
                raise ValueError("topk_shape_mismatch")
            return cache.process(evt)
        if isinstance(self.shape, MultiTableJoinShape):
            return process_join_event(self.shape, cache, evt, self.aux_state)
        return process_event(self.shape, cache, evt)

    def _make_tx_violation_decision(
        self, reason: str, tx_id: str | None, lsn: str | None = None
    ) -> Decision:
        clock = self._advance_boundary_clock(lsn or tx_id)
        cert = Certificate(
            shape=self.shape.name,
            event_id=str(tx_id or "tx_boundary"),
            relation=self._shape_relation_name(),
            decision_kind=DecisionKind.INVALIDATE,
            reason_code=reason,
            boundary_clock=clock,
        )
        return Decision.invalidate(reason, cert)

    def _make_preserve_tx_decision(
        self, reason: str, tx_id: str | None, lsn: str | None = None
    ) -> Decision:
        clock = self._advance_boundary_clock(lsn or tx_id)
        cert = Certificate(
            shape=self.shape.name,
            event_id=str(tx_id or "tx_boundary"),
            relation=self._shape_relation_name(),
            decision_kind=DecisionKind.PRESERVE,
            reason_code=reason,
            boundary_clock=clock,
        )
        return Decision.preserve(reason, cert)

    def _reset_schema_tracking_for_ddl(self, rec: WalParsedRecord) -> None:
        rel = rec.relation or "*"
        if rel == "*":
            self._known_table_cols.clear()
            self._known_table_types.clear()
            return
        bare_rel = rel.split(".")[-1]
        for k in list(self._known_table_cols.keys()):
            if k == rel or k.split(".")[-1] == bare_rel:
                self._known_table_cols.pop(k, None)
        for k in list(self._known_table_types.keys()):
            if k == rel or k.split(".")[-1] == bare_rel:
                self._known_table_types.pop(k, None)

    def _check_implicit_schema_evolution(self, rec: WalParsedRecord) -> bool:
        """
        Returns True if `rec` exhibits column-type or full-row column-set drift
        for `rec.relation` compared to previously observed schema metadata.
        """
        if rec.record_kind == "SCHEMA_CHANGE" or (
            rec.event is not None and rec.event.schema_change
        ):
            self._reset_schema_tracking_for_ddl(rec)
            return False

        rel = rec.relation
        if not rel or rel == "*":
            return False

        # 1. Explicit column type metadata drift (from Debezium schema or wal2json columns)
        if rec.column_types:
            prev_types = self._known_table_types.get(rel)
            if prev_types is None:
                self._known_table_types[rel] = dict(rec.column_types)
            else:
                if set(prev_types.keys()) != set(rec.column_types.keys()):
                    self._known_table_types[rel] = dict(rec.column_types)
                    return True
                for c_name, c_type in rec.column_types.items():
                    if prev_types.get(c_name) != c_type:
                        self._known_table_types[rel] = dict(rec.column_types)
                        return True

        # 2. Full-row column key-set drift across INSERT or full-row UPDATE events
        evt = rec.event
        if evt is not None and evt.operation in ("INSERT", "UPDATE") and evt.new:
            observed_cols = frozenset(evt.new.keys()) | frozenset(
                str(c).lower() for c in evt.unavailable_cols
            )
            prev_cols = self._known_table_cols.get(rel)
            if prev_cols is None:
                self._known_table_cols[rel] = observed_cols
                if (
                    evt.operation == "UPDATE"
                    and evt.old
                    and (rel in self.complete_relations or len(evt.old) > 1)
                ):
                    old_cols = frozenset(str(k).lower() for k in evt.old.keys())
                    if old_cols != observed_cols:
                        return True
            elif observed_cols != prev_cols:
                self._known_table_cols[rel] = observed_cols
                return True

        return False

    def _apply_single_record(
        self,
        rec: WalParsedRecord,
        cache: _CacheT,
        on_invalidate: InvalidateCallback | None = None,
    ) -> tuple[Decision, _CacheT]:
        if isinstance(cache, JoinCacheManager):
            self.aux_state = cache.aux_state
        rec_clock = self._advance_boundary_clock(
            rec.lsn
            or (rec.event.boundary_clock if rec.event else None)
            or (str(rec.event.event_id) if rec.event else None)
            or rec.tx_id
        )
        if self._check_implicit_schema_evolution(rec):
            schema_evt = WriteEvent(
                relation=rec.relation or "*",
                event_id=rec.event.event_id if rec.event else "schema_drift",
                explicit_operation="SCHEMA_CHANGE",
                schema_change=True,
                boundary_clock=rec_clock,
            )
            dec = self._stamp_decision_clock(
                self._process_only(cache, schema_evt), rec_clock
            )
            if dec.kind in (DecisionKind.INVALIDATE, DecisionKind.UNSUPPORTED):
                cache = self._invoke_on_invalidate(cache, on_invalidate)
            return dec, cache

        assert rec.event is not None
        if self.is_invalidated:
            dec = self._make_tx_violation_decision(
                "cache_requires_rebuild", rec.tx_id, rec_clock
            )
            return dec, self._invoke_on_invalidate(cache, on_invalidate)
        dec = self._stamp_decision_clock(
            self._process_only(cache, rec.event), rec_clock
        )
        if dec.kind in (DecisionKind.INVALIDATE, DecisionKind.UNSUPPORTED):
            cache = self._invoke_on_invalidate(cache, on_invalidate)
        return dec, cache

    def ingest(
        self,
        payload: Mapping[str, Any],
        cache: _CacheT,
        on_invalidate: InvalidateCallback | None = None,
    ) -> tuple[list[Decision], _CacheT]:
        """
        Ingest a single WAL payload or `wal2json` v1 transaction batch.
        Returns `(decisions_emitted, updated_cache)`.
        While inside an open `BEGIN ...` transaction, data events and savepoints
        are buffered until `COMMIT` (or discarded on `ROLLBACK` / sliced on
        `ROLLBACK_TO_SAVEPOINT`).
        """
        if isinstance(cache, JoinCacheManager):
            self.aux_state = cache.aux_state

        if isinstance(payload, Mapping):
            body: Mapping[str, Any] = (
                payload["payload"]
                if isinstance(payload.get("payload"), Mapping)
                else payload
            )
            if "change" in body and isinstance(body.get("change"), list):
                batch_tx_id = (
                    str(body.get("xid"))
                    if body.get("xid") is not None
                    else (
                        str(body.get("txId"))
                        if body.get("txId") is not None
                        else (
                            str(body.get("id")) if body.get("id") is not None else None
                        )
                    )
                )
                raw_batch_lsn = body.get("nextlsn", body.get("lsn"))
                batch_lsn = (
                    str(raw_batch_lsn)
                    if raw_batch_lsn is not None and str(raw_batch_lsn) != ""
                    else None
                )
                if self._active_tx_id is None and (
                    (
                        batch_lsn is not None
                        and is_lsn_at_or_below_watermark(batch_lsn, self.watermark_lsn)
                    )
                    or (
                        batch_tx_id is not None
                        and batch_tx_id in self._committed_tx_ids
                    )
                ):
                    return [
                        self._make_preserve_tx_decision(
                            "duplicate_lsn_skipped", batch_tx_id, batch_lsn
                        )
                    ], cache

                decoder = PostgresLogicalStreamDecoder(
                    target_schema="",
                    complete_relations=self.complete_relations,
                    numeric_cols=self.numeric_cols,
                )
                try:
                    events = decoder.decode_wal2json_payload(
                        dict(body),
                        complete_relations=self.complete_relations,
                        numeric_cols=self.numeric_cols,
                        toast_placeholder=self.toast_placeholder,
                    )
                except ValueError:
                    self._tx_buffer.clear()
                    self._savepoints.clear()
                    self._active_tx_id = None
                    dec = self._make_tx_violation_decision(
                        "malformed_wal_batch", batch_tx_id, batch_lsn
                    )
                    cache = self._invoke_on_invalidate(cache, on_invalidate)
                    return [dec], cache
                raw_changes = body.get("change", [])
                parsed_records: list[WalParsedRecord] = []
                for idx, evt in enumerate(events):
                    c_types: dict[str, str] = {}
                    ch_lsn: str | None = None
                    if idx < len(raw_changes) and isinstance(raw_changes[idx], Mapping):
                        ch = raw_changes[idx]
                        raw_ch_lsn = ch.get("nextlsn", ch.get("lsn"))
                        if raw_ch_lsn is not None and str(raw_ch_lsn) != "":
                            ch_lsn = str(raw_ch_lsn)
                        c_names = ch.get("columnnames", [])
                        c_tlist = ch.get("columntypes", [])
                        if (
                            isinstance(c_names, list)
                            and isinstance(c_tlist, list)
                            and len(c_names) == len(c_tlist)
                        ):
                            c_types = {
                                str(n).lower(): str(t).lower()
                                for n, t in zip(c_names, c_tlist)
                            }
                    parsed_records.append(
                        WalParsedRecord(
                            record_kind="DATA",
                            tx_id=batch_tx_id,
                            event=evt,
                            relation=normalize_relation(evt.relation),
                            column_types=c_types,
                            lsn=ch_lsn or batch_lsn,
                        )
                    )

                if self._active_tx_id is not None:
                    if (
                        batch_tx_id is not None
                        and self._active_tx_id != "__anonymous_tx__"
                        and batch_tx_id != self._active_tx_id
                    ):
                        self._tx_buffer.clear()
                        self._savepoints.clear()
                        self._active_tx_id = None
                        dec = self._make_tx_violation_decision(
                            "transaction_boundary_violation", batch_tx_id, batch_lsn
                        )
                        cache = self._invoke_on_invalidate(cache, on_invalidate)
                        return [dec], cache
                    self._tx_buffer.extend(parsed_records)
                    return [], cache

                if (
                    self.strict_transactions
                    and batch_tx_id is None
                    and batch_lsn is None
                ):
                    dec = self._make_tx_violation_decision(
                        "transaction_boundary_violation", batch_tx_id, batch_lsn
                    )
                    cache = self._invoke_on_invalidate(cache, on_invalidate)
                    return [dec], cache

                if parsed_records and self.watermark_lsn is not None:
                    filtered_records = [
                        item
                        for item in parsed_records
                        if not (
                            item.lsn is not None
                            and is_lsn_at_or_below_watermark(
                                item.lsn, self.watermark_lsn
                            )
                        )
                    ]
                    if not filtered_records:
                        return [
                            self._make_preserve_tx_decision(
                                "duplicate_lsn_skipped", batch_tx_id, batch_lsn
                            )
                        ], cache
                    parsed_records = filtered_records

                decisions_batch: list[Decision] = []
                tx_invalidated = False
                for item in parsed_records:
                    if tx_invalidated:
                        self._check_implicit_schema_evolution(item)
                        d = self._make_tx_violation_decision(
                            "cache_requires_rebuild", item.tx_id, item.lsn
                        )
                        decisions_batch.append(d)
                    else:
                        d, cache = self._apply_single_record(item, cache, None)
                        decisions_batch.append(d)
                        if d.kind in (
                            DecisionKind.INVALIDATE,
                            DecisionKind.UNSUPPORTED,
                        ):
                            tx_invalidated = True

                if tx_invalidated:
                    cache = self._invoke_on_invalidate(cache, on_invalidate)

                if not decisions_batch:
                    decisions_batch.append(
                        self._make_preserve_tx_decision(
                            "empty_transaction", batch_tx_id, batch_lsn
                        )
                    )
                elif batch_lsn is not None:
                    self._advance_boundary_clock(batch_lsn)
                elif (
                    all(item.lsn is None for item in parsed_records)
                    and batch_tx_id is not None
                ):
                    self._advance_boundary_clock(batch_tx_id)

                if batch_tx_id is not None:
                    self._committed_tx_ids.add(batch_tx_id)
                for item in parsed_records:
                    if (
                        item.event is not None
                        and item.event.event_id
                        and str(item.event.event_id)
                        not in _NON_UNIQUE_DEFAULT_EVENT_IDS
                    ):
                        self._committed_event_ids.add(str(item.event.event_id))
                eff_batch_lsn = (
                    batch_lsn
                    if (
                        batch_lsn is not None
                        and parse_postgres_lsn(batch_lsn) is not None
                    )
                    else (parsed_records[-1].lsn if parsed_records else None)
                )
                self._persist_watermark(eff_batch_lsn)
                return decisions_batch, cache

        rec = parse_wal_record(
            payload,
            toast_placeholder=self.toast_placeholder,
            numeric_cols=self.numeric_cols,
            complete_relations=self.complete_relations,
        )

        if rec.record_kind == "BEGIN":
            if self._active_tx_id is not None:
                self._tx_buffer.clear()
                self._savepoints.clear()
                self._active_tx_id = None
                dec = self._make_tx_violation_decision(
                    "transaction_boundary_violation", rec.tx_id, rec.lsn
                )
                cache = self._invoke_on_invalidate(cache, on_invalidate)
                return [dec], cache
            self._advance_boundary_clock(rec.lsn or rec.tx_id)
            self._active_tx_id = rec.tx_id or "__anonymous_tx__"
            self._tx_buffer = []
            self._savepoints = []
            return [], cache

        if rec.record_kind in (
            "SAVEPOINT",
            "ROLLBACK_TO_SAVEPOINT",
            "RELEASE_SAVEPOINT",
        ):
            if self._active_tx_id is None or (
                rec.tx_id is not None
                and self._active_tx_id != "__anonymous_tx__"
                and rec.tx_id != self._active_tx_id
            ):
                self._tx_buffer.clear()
                self._savepoints.clear()
                self._active_tx_id = None
                dec = self._make_tx_violation_decision(
                    "transaction_boundary_violation", rec.tx_id, rec.lsn
                )
                cache = self._invoke_on_invalidate(cache, on_invalidate)
                return [dec], cache

            sp_target = rec.savepoint_name or "__default_sp__"
            if rec.record_kind == "SAVEPOINT":
                self._savepoints.append((sp_target, len(self._tx_buffer)))
                if rec.lsn is not None:
                    self._advance_boundary_clock(rec.lsn)
                return [], cache

            found_idx: int | None = None
            for idx in range(len(self._savepoints) - 1, -1, -1):
                if self._savepoints[idx][0] == sp_target:
                    found_idx = idx
                    break

            if found_idx is None:
                self._tx_buffer.clear()
                self._savepoints.clear()
                self._active_tx_id = None
                dec = self._make_tx_violation_decision(
                    "transaction_boundary_violation", rec.tx_id, rec.lsn
                )
                cache = self._invoke_on_invalidate(cache, on_invalidate)
                return [dec], cache

            if rec.record_kind == "ROLLBACK_TO_SAVEPOINT":
                _, saved_len = self._savepoints[found_idx]
                self._tx_buffer = self._tx_buffer[:saved_len]
                self._savepoints = self._savepoints[: found_idx + 1]
                return [
                    self._make_preserve_tx_decision(
                        "savepoint_rollback", rec.tx_id, rec.lsn
                    )
                ], cache

            # RELEASE_SAVEPOINT
            self._savepoints = self._savepoints[:found_idx]
            if rec.lsn is not None:
                self._advance_boundary_clock(rec.lsn)
            return [], cache

        if rec.record_kind == "ROLLBACK":
            if self._active_tx_id is None:
                if self.strict_transactions:
                    dec = self._make_tx_violation_decision(
                        "transaction_boundary_violation", rec.tx_id, rec.lsn
                    )
                    cache = self._invoke_on_invalidate(cache, on_invalidate)
                    return [dec], cache
                return [
                    self._make_preserve_tx_decision(
                        "transaction_rollback", rec.tx_id, rec.lsn
                    )
                ], cache

            if (
                rec.tx_id is not None
                and self._active_tx_id != "__anonymous_tx__"
                and rec.tx_id != self._active_tx_id
            ):
                self._tx_buffer.clear()
                self._savepoints.clear()
                self._active_tx_id = None
                dec = self._make_tx_violation_decision(
                    "transaction_boundary_violation", rec.tx_id, rec.lsn
                )
                cache = self._invoke_on_invalidate(cache, on_invalidate)
                return [dec], cache

            self._tx_buffer.clear()
            self._savepoints.clear()
            self._active_tx_id = None
            return [
                self._make_preserve_tx_decision(
                    "transaction_rollback", rec.tx_id, rec.lsn
                )
            ], cache

        if rec.record_kind == "COMMIT":
            if (
                rec.lsn is not None
                and is_lsn_at_or_below_watermark(rec.lsn, self.watermark_lsn)
            ) or (
                rec.tx_id is not None
                and rec.tx_id != "__anonymous_tx__"
                and rec.tx_id in self._committed_tx_ids
            ):
                self._tx_buffer.clear()
                self._savepoints.clear()
                self._active_tx_id = None
                return [
                    self._make_preserve_tx_decision(
                        "duplicate_lsn_skipped", rec.tx_id, rec.lsn
                    )
                ], cache

            if self._active_tx_id is None:
                dec = self._make_tx_violation_decision(
                    "transaction_boundary_violation", rec.tx_id, rec.lsn
                )
                cache = self._invoke_on_invalidate(cache, on_invalidate)
                return [dec], cache

            if (
                rec.tx_id is not None
                and self._active_tx_id != "__anonymous_tx__"
                and rec.tx_id != self._active_tx_id
            ):
                self._tx_buffer.clear()
                self._savepoints.clear()
                self._active_tx_id = None
                dec = self._make_tx_violation_decision(
                    "transaction_boundary_violation", rec.tx_id, rec.lsn
                )
                cache = self._invoke_on_invalidate(cache, on_invalidate)
                return [dec], cache

            if (
                rec.expected_event_count is not None
                and rec.expected_event_count != len(self._tx_buffer)
            ):
                self._tx_buffer.clear()
                self._savepoints.clear()
                self._active_tx_id = None
                dec = self._make_tx_violation_decision(
                    "transaction_boundary_violation", rec.tx_id, rec.lsn
                )
                cache = self._invoke_on_invalidate(cache, on_invalidate)
                return [dec], cache

            eff_tx_id = rec.tx_id or self._active_tx_id
            buffered = list(self._tx_buffer)
            self._tx_buffer.clear()
            self._savepoints.clear()
            self._active_tx_id = None

            if buffered and self.watermark_lsn is not None:
                filtered_buffered = [
                    item
                    for item in buffered
                    if not (
                        item.lsn is not None
                        and is_lsn_at_or_below_watermark(item.lsn, self.watermark_lsn)
                    )
                ]
                if not filtered_buffered:
                    return [
                        self._make_preserve_tx_decision(
                            "duplicate_lsn_skipped", rec.tx_id, rec.lsn
                        )
                    ], cache
                buffered = filtered_buffered

            decisions: list[Decision] = []
            tx_invalidated = False
            for item in buffered:
                if tx_invalidated:
                    self._check_implicit_schema_evolution(item)
                    d = self._make_tx_violation_decision(
                        "cache_requires_rebuild", item.tx_id, item.lsn
                    )
                    decisions.append(d)
                else:
                    d, cache = self._apply_single_record(item, cache, None)
                    decisions.append(d)
                    if d.kind in (DecisionKind.INVALIDATE, DecisionKind.UNSUPPORTED):
                        tx_invalidated = True

            if tx_invalidated:
                cache = self._invoke_on_invalidate(cache, on_invalidate)

            if not decisions:
                decisions.append(
                    self._make_preserve_tx_decision(
                        "empty_transaction", rec.tx_id, rec.lsn
                    )
                )
            elif rec.lsn is not None:
                self._advance_boundary_clock(rec.lsn)
            elif all(item.lsn is None for item in buffered) and rec.tx_id is not None:
                self._advance_boundary_clock(rec.tx_id)

            if eff_tx_id and eff_tx_id != "__anonymous_tx__":
                self._committed_tx_ids.add(eff_tx_id)
            for item in buffered:
                if (
                    item.event is not None
                    and item.event.event_id
                    and str(item.event.event_id) not in _NON_UNIQUE_DEFAULT_EVENT_IDS
                ):
                    self._committed_event_ids.add(str(item.event.event_id))
            eff_commit_lsn = (
                rec.lsn
                if (rec.lsn is not None and parse_postgres_lsn(rec.lsn) is not None)
                else (buffered[-1].lsn if buffered else None)
            )
            self._persist_watermark(eff_commit_lsn)
            return decisions, cache

        # DATA or SCHEMA_CHANGE record
        if self._active_tx_id is not None:
            if (
                rec.tx_id is not None
                and self._active_tx_id != "__anonymous_tx__"
                and rec.tx_id != self._active_tx_id
            ):
                self._tx_buffer.clear()
                self._savepoints.clear()
                self._active_tx_id = None
                dec = self._make_tx_violation_decision(
                    "transaction_boundary_violation", rec.tx_id, rec.lsn
                )
                cache = self._invoke_on_invalidate(cache, on_invalidate)
                return [dec], cache
            self._tx_buffer.append(rec)
            return [], cache

        if self.strict_transactions:
            dec = self._make_tx_violation_decision(
                "transaction_boundary_violation", rec.tx_id, rec.lsn
            )
            cache = self._invoke_on_invalidate(cache, on_invalidate)
            return [dec], cache

        rec_lsn = rec.lsn
        evt_id = (
            str(rec.event.event_id)
            if (
                rec.event is not None
                and rec.event.event_id
                and str(rec.event.event_id) not in _NON_UNIQUE_DEFAULT_EVENT_IDS
            )
            else None
        )
        if (
            rec_lsn is not None
            and is_lsn_at_or_below_watermark(rec_lsn, self.watermark_lsn)
        ) or (evt_id is not None and evt_id in self._committed_event_ids):
            return [
                self._make_preserve_tx_decision(
                    "duplicate_lsn_skipped", rec.tx_id, rec_lsn
                )
            ], cache

        d, cache = self._apply_single_record(rec, cache, on_invalidate)
        if evt_id is not None:
            self._committed_event_ids.add(evt_id)
        self._persist_watermark(rec_lsn)
        return [d], cache

    def finalize(
        self,
        cache: _CacheT,
        on_invalidate: InvalidateCallback | None = None,
    ) -> tuple[list[Decision], _CacheT]:
        """
        Check for dangling uncommitted transactions at the end of a WAL stream.
        If `strict_transactions` is True, an unclosed transaction triggers
        `invalidate("transaction_boundary_violation")`; otherwise uncommitted
        events are discarded as rolled back.
        """
        if self._active_tx_id is None:
            return [], cache

        dangling_tx = self._active_tx_id
        self._tx_buffer.clear()
        self._savepoints.clear()
        self._active_tx_id = None
        if self.strict_transactions:
            dec = self._make_tx_violation_decision(
                "transaction_boundary_violation", dangling_tx
            )
            cache = self._invoke_on_invalidate(cache, on_invalidate)
            return [dec], cache

        return [
            self._make_preserve_tx_decision(
                "uncommitted_transaction_discarded", dangling_tx
            )
        ], cache


@dataclass
class PostgresWALMessage:
    lsn: str
    action: str
    schema: str
    table: str
    identity_cols: list[str]
    old_tuple: dict[str, Any]
    new_tuple: dict[str, Any]


def _cdc_operation(value: Any) -> str:
    if type(value) is not str:
        raise ValueError("CDC operation must be a string")
    operations = {
        "I": "INSERT",
        "U": "UPDATE",
        "D": "DELETE",
        "INSERT": "INSERT",
        "UPDATE": "UPDATE",
        "DELETE": "DELETE",
    }
    try:
        return operations[value.upper()]
    except KeyError as exc:
        raise ValueError("unsupported CDC operation") from exc


def _cdc_row(names: Any, values: Any) -> dict[str, Any]:
    if not isinstance(names, list) or not isinstance(values, list):
        raise ValueError("CDC columns and values must be arrays")
    if len(names) != len(values):
        raise ValueError("CDC column/value lengths differ")
    if any(type(name) is not str or not name for name in names):
        raise ValueError("CDC column names must be nonempty strings")
    if len(set(names)) != len(names):
        raise ValueError("duplicate CDC column names")
    return dict(zip(names, values))


def _decode_wal2json_v1_change(
    change: dict[str, Any],
    idx: int,
    default_lsn: str | None = None,
    *,
    replica_identity_full: bool = False,
    complete_relations: Iterable[str] = (),
    numeric_cols: Iterable[str] = (),
    toast_placeholder: str = DEBEZIUM_UNAVAILABLE_VALUE,
) -> WriteEvent:
    operation = _cdc_operation(change.get("kind", change.get("action")))
    if (
        "kind" in change
        and "action" in change
        and _cdc_operation(change["action"]) != operation
    ):
        raise ValueError("contradictory CDC operation labels")
    table = change.get("table")
    if type(table) is not str or not table:
        raise ValueError("CDC table must be a nonempty string")
    names = change.get("columnnames", [])
    new = (
        {}
        if operation == "DELETE" and "columnvalues" not in change
        else _cdc_row(names, change.get("columnvalues", []))
    )
    old: dict[str, Any] = {}
    if "oldvalues" in change:
        old_names = change.get("oldnames", names)
        old = _cdc_row(old_names, change["oldvalues"])
    keys = change.get("oldkeys", {})
    if not isinstance(keys, dict):
        raise ValueError("CDC oldkeys must be an object")
    old_keys = _cdc_row(keys.get("keynames", []), keys.get("keyvalues", []))
    if any(key in old and old[key] != value for key, value in old_keys.items()):
        raise ValueError("contradictory CDC oldkeys and oldvalues")
    old.update(old_keys)
    if operation == "INSERT" and old:
        raise ValueError("INSERT cannot carry an old image")
    if operation == "DELETE" and new:
        raise ValueError("DELETE cannot carry a new image")

    numeric_cols_set = frozenset(str(c).lower() for c in numeric_cols)
    toast_placeholders = frozenset(
        {toast_placeholder, DEBEZIUM_UNAVAILABLE_VALUE, WAL2JSON_UNAVAILABLE_VALUE}
    )
    col_types: dict[str, str] = {}
    raw_col_types = change.get("columntypes")
    if isinstance(raw_col_types, list) and len(raw_col_types) == len(names):
        col_types = {
            str(n).lower(): str(t).lower()
            for n, t in zip(names, raw_col_types)
            if isinstance(n, str) and isinstance(t, str) and n and t
        }
    raw_key_types = keys.get("keytypes")
    key_names = keys.get("keynames", [])
    if isinstance(raw_key_types, list) and len(raw_key_types) == len(key_names):
        for n, t in zip(key_names, raw_key_types):
            if isinstance(n, str) and isinstance(t, str) and n and t:
                col_types.setdefault(n.lower(), t.lower())

    raw_old_keys = set(old.keys())
    unavail_cols: set[str] = set()
    if numeric_cols_set or col_types:
        coerced_old: dict[str, Any] = {}
        for k, v in old.items():
            ck = str(k).lower()
            if isinstance(v, str) and v in toast_placeholders:
                unavail_cols.add(ck)
                continue
            coerced_old[k] = _coerce_wal_value(
                ck, v, col_types.get(ck), numeric_cols_set
            )
        old = coerced_old

        coerced_new: dict[str, Any] = {}
        for k, v in new.items():
            ck = str(k).lower()
            if isinstance(v, str) and v in toast_placeholders:
                unavail_cols.add(ck)
                continue
            coerced_new[k] = _coerce_wal_value(
                ck, v, col_types.get(ck), numeric_cols_set
            )
        new = coerced_new
    else:
        for k, v in list(old.items()):
            if isinstance(v, str) and v in toast_placeholders:
                unavail_cols.add(str(k).lower())
                old.pop(k, None)
        for k, v in list(new.items()):
            if isinstance(v, str) and v in toast_placeholders:
                unavail_cols.add(str(k).lower())
                new.pop(k, None)

    complete_rels_norm = {
        normalize_relation(str(r)) for r in complete_relations if str(r).strip()
    }
    norm_tbl = normalize_relation(table)
    is_complete_rel = (
        replica_identity_full
        or (bool(norm_tbl) and norm_tbl in complete_rels_norm)
        or "*" in complete_rels_norm
        or bool(change.get("replica_identity_full"))
    )

    old_complete = False
    new_complete = False
    changed_complete = False
    changed_cols_set: set[str] = set(old) | set(new)

    if is_complete_rel:
        has_all_old_cols = (
            "oldvalues" in change
            or bool(change.get("old_image_complete"))
            or (bool(names) and isinstance(names, list) and raw_old_keys >= set(names))
            or (
                operation == "DELETE"
                and not names
                and len(raw_old_keys) > 1
                and change.get("old_image_complete") is not False
            )
        )
        if operation == "INSERT" and bool(new):
            old_complete = True
            new_complete = True
            changed_complete = True
            changed_cols_set = set(new)
        elif operation == "DELETE" and has_all_old_cols:
            old_complete = True
            new_complete = True
            changed_complete = True
            changed_cols_set = set(old)
        elif operation == "UPDATE" and has_all_old_cols and bool(new):
            old_complete = True
            new_complete = True
            changed_complete = True
            changed_cols_set = {
                k
                for k in (set(old) | set(new))
                if k not in old or k not in new or not _values_equal(old[k], new[k])
            }

    raw_lsn = change.get("nextlsn", change.get("lsn", default_lsn))
    lsn_str = str(raw_lsn) if raw_lsn is not None and str(raw_lsn) != "" else "0"
    return WriteEvent(
        relation=table,
        changed_cols=changed_cols_set,
        old=old,
        new=new,
        event_id=f"wal_{lsn_str}_{idx}",
        operation=operation,
        unavailable_cols=unavail_cols,
        boundary_clock=lsn_str if lsn_str != "0" else None,
        old_image_complete=old_complete,
        new_image_complete=new_complete,
        changed_cols_complete=changed_complete,
    )


class PostgresLogicalStreamDecoder:
    """
    Decode PostgreSQL `wal2json` v1 row arrays (`columnnames`/`columnvalues`/
    `oldvalues`/`oldkeys`) and decoded `pgoutput` tuple wrappers.

    Observed tuples do not establish replica-identity or schema completeness;
    `old_image_complete`, `new_image_complete`, and `changed_cols_complete`
    therefore remain `False` by default so same-relation certification
    invalidates safely unless completeness is established via
    `replica_identity_full=True` or `complete_relations`.
    """

    def __init__(
        self,
        target_schema: str = "public",
        *,
        replica_identity_full: bool = False,
        complete_relations: Iterable[str] = (),
        numeric_cols: Iterable[str] = (),
    ) -> None:
        self.target_schema = target_schema
        self.replica_identity_full = replica_identity_full
        self.complete_relations: frozenset[str] = frozenset(
            normalize_relation(str(r)) for r in complete_relations if str(r).strip()
        )
        self.numeric_cols: frozenset[str] = frozenset(
            str(c).lower() for c in numeric_cols
        )

    def decode_wal2json_payload(
        self,
        raw_payload: str | dict[str, Any],
        *,
        replica_identity_full: bool | None = None,
        complete_relations: Iterable[str] | None = None,
        numeric_cols: Iterable[str] | None = None,
        toast_placeholder: str = DEBEZIUM_UNAVAILABLE_VALUE,
    ) -> list[WriteEvent]:
        data = json.loads(raw_payload) if isinstance(raw_payload, str) else raw_payload
        if not isinstance(data, dict):
            raise ValueError("CDC payload must be an object")
        changes = data.get("change", [data])
        if not isinstance(changes, list):
            raise ValueError("CDC change must be an array")
        top_lsn = data.get(
            "nextlsn", data.get("lsn", data.get("xid", data.get("txId")))
        )
        top_lsn_str = str(top_lsn) if top_lsn is not None else None
        eff_full = (
            self.replica_identity_full
            if replica_identity_full is None
            else replica_identity_full
        ) or bool(data.get("replica_identity_full"))
        eff_complete = (
            self.complete_relations
            if complete_relations is None
            else frozenset(
                normalize_relation(str(r)) for r in complete_relations if str(r).strip()
            )
        )
        eff_numeric = (
            self.numeric_cols
            if numeric_cols is None
            else frozenset(str(c).lower() for c in numeric_cols)
        )
        events: list[WriteEvent] = []
        for idx, change in enumerate(changes):
            if not isinstance(change, dict):
                raise ValueError("CDC change entry must be an object")
            if (
                self.target_schema
                and change.get("schema", "public") != self.target_schema
            ):
                continue
            events.append(
                _decode_wal2json_v1_change(
                    change,
                    idx,
                    top_lsn_str,
                    replica_identity_full=eff_full,
                    complete_relations=eff_complete,
                    numeric_cols=eff_numeric,
                    toast_placeholder=toast_placeholder,
                )
            )
        return events

    def decode_pgoutput_dict(
        self,
        table: str,
        action: str,
        old_tuple: dict[str, Any] | None,
        new_tuple: dict[str, Any] | None,
        event_id: str = "pgout_001",
        *,
        replica_identity_full: bool | None = None,
        complete_relations: Iterable[str] | None = None,
    ) -> WriteEvent:
        operation = _cdc_operation(action)
        if type(table) is not str or not table:
            raise ValueError("CDC table must be a nonempty string")
        if old_tuple is not None and not isinstance(old_tuple, dict):
            raise ValueError("old tuple must be an object or None")
        if new_tuple is not None and not isinstance(new_tuple, dict):
            raise ValueError("new tuple must be an object or None")
        old = dict(old_tuple) if old_tuple is not None else {}
        new = dict(new_tuple) if new_tuple is not None else {}
        if operation == "INSERT" and old:
            raise ValueError("INSERT cannot carry an old image")
        if operation == "DELETE" and new:
            raise ValueError("DELETE cannot carry a new image")

        eff_full = (
            self.replica_identity_full
            if replica_identity_full is None
            else replica_identity_full
        )
        eff_complete = (
            self.complete_relations
            if complete_relations is None
            else frozenset(
                normalize_relation(str(r)) for r in complete_relations if str(r).strip()
            )
        )
        is_complete = (
            eff_full or normalize_relation(table) in eff_complete or "*" in eff_complete
        )
        old_complete = False
        new_complete = False
        changed_complete = False
        changed_cols_set: set[str] = set(old) | set(new)
        if is_complete:
            if operation == "INSERT" and bool(new):
                old_complete = True
                new_complete = True
                changed_complete = True
                changed_cols_set = set(new)
            elif operation == "DELETE" and bool(old):
                old_complete = True
                new_complete = True
                changed_complete = True
                changed_cols_set = set(old)
            elif operation == "UPDATE" and bool(old) and bool(new):
                old_complete = True
                new_complete = True
                changed_complete = True
                changed_cols_set = {
                    k
                    for k in (set(old) | set(new))
                    if k not in old or k not in new or not _values_equal(old[k], new[k])
                }

        return WriteEvent(
            relation=table,
            changed_cols=changed_cols_set,
            old=old,
            new=new,
            event_id=event_id,
            operation=operation,
            old_image_complete=old_complete,
            new_image_complete=new_complete,
            changed_cols_complete=changed_complete,
        )
