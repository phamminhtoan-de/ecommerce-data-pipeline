import csv
import io
import time

from sqlalchemy import text

from src.config.settings import TGT_DB_SCHEMA
from src.core import get_logger
from src.schema_manager import add_missing_target_columns
from src.state_store import (
    reset_table_checkpoint,
    upsert_chunk_checkpoint,
    upsert_watermark_state,
)

logger = get_logger(__name__)


class ChunkLoadError(Exception):
    def __init__(self, original_error, batch_idx, committed_rows, last_checkpoint_wm):
        super().__init__(str(original_error))
        self.original_error = original_error
        self.batch_idx = batch_idx
        self.committed_rows = committed_rows
        self.last_checkpoint_wm = last_checkpoint_wm


def copy_rows_to_postgres(table, conn, keys, data_iter):
    quote = conn.dialect.identifier_preparer.quote_identifier
    dbapi_conn = conn.connection
    with dbapi_conn.cursor() as cur, io.StringIO() as s_buf:
        writer = csv.writer(s_buf, delimiter="\t", quotechar='"', quoting=csv.QUOTE_MINIMAL)
        writer.writerows(data_iter)
        s_buf.seek(0)

        tbl = f"{quote(table.schema)}.{quote(table.name)}" if table.schema else quote(table.name)
        cols = ", ".join(quote(k) for k in keys)
        copy_sql = f"COPY {tbl} ({cols}) FROM STDIN WITH (FORMAT CSV, DELIMITER E'\\t', NULL '')"
        cur.copy_expert(sql=copy_sql, file=s_buf)


def load_table_chunks(
    chunk_stream,
    table_name,
    strategy,
    tgt_engine,
    tgt_schema=TGT_DB_SCHEMA,
    logical_name=None,
    rule=None,
    batch_id=None,
):
    total_rows = 0
    norm_strategy = str(strategy).lower().strip()
    rule = rule or {}
    watermark_column = rule.get("watermark_column")

    if norm_strategy == "full":
        last_batch_id = batch_id
        chunk_idx = 0
        try:
            with tgt_engine.begin() as conn:
                quote = conn.dialect.identifier_preparer.quote_identifier
                quoted_table = f"{quote(tgt_schema)}.{quote(table_name)}"
                conn.execute(text(f"TRUNCATE TABLE {quoted_table};"))
                logger.info(f"Đã làm sạch (TRUNCATE) bảng {quoted_table} (giữ nguyên cấu trúc DDL).")

                for chunk in chunk_stream:
                    chunk_idx += 1
                    if chunk.empty:
                        continue
                    if "_batch_id" in chunk.columns:
                        last_batch_id = str(chunk["_batch_id"].iloc[0])
                    chunk.to_sql(
                        name=table_name,
                        con=conn,
                        schema=tgt_schema,
                        if_exists="append",
                        index=False,
                        method=copy_rows_to_postgres,
                    )
                    total_rows += len(chunk)
                    if chunk_idx == 1 or chunk_idx % 10 == 0:
                        logger.debug(
                            f"Full load chunk #{chunk_idx} '{logical_name or table_name}': "
                            f"{len(chunk):,} dòng (lũy kế {total_rows:,} dòng)"
                        )

                if logical_name and watermark_column:
                    max_val = conn.execute(
                        text(f"SELECT MAX({quote(watermark_column)}) FROM {quoted_table};")
                    ).scalar()
                    if max_val is not None:
                        upsert_watermark_state(
                            conn=conn,
                            tgt_schema=tgt_schema,
                            logical_name=logical_name,
                            target_table=table_name,
                            watermark_column=watermark_column,
                            max_watermark=max_val,
                            batch_id=last_batch_id,
                            overwrite=True,
                        )
                        logger.info(
                            f"Đã cập nhật mốc watermark ban đầu cho '{logical_name}' "
                            f"({watermark_column} = {str(max_val)[:19]}) sau khi nạp Full Refresh."
                        )
        except Exception as exc:
            raise ChunkLoadError(
                original_error=exc,
                batch_idx=chunk_idx,
                committed_rows=0,
                last_checkpoint_wm=None,
            ) from exc
        return total_rows

    import pandas as pd

    batch_idx = 0
    last_checkpoint_wm = None
    if logical_name and not rule.get("resume_in_progress"):
        reset_table_checkpoint(
            tgt_engine,
            logical_name,
            table_name,
            watermark_column,
            batch_id or "BATCH_INIT",
        )

    try:
        for chunk in chunk_stream:
            batch_idx += 1
            chunk_rows = len(chunk)
            if chunk_rows == 0:
                continue

            chunk_max_wm = None
            if watermark_column and watermark_column in chunk.columns:
                c_max = pd.to_datetime(chunk[watermark_column], errors="coerce").max()
                if pd.notna(c_max):
                    chunk_max_wm = c_max

            chunk_batch_id = (
                str(chunk["_batch_id"].iloc[0])
                if "_batch_id" in chunk.columns
                else batch_id
            )

            with tgt_engine.begin() as conn:
                chunk.to_sql(
                    name=table_name,
                    con=conn,
                    schema=tgt_schema,
                    if_exists="append",
                    index=False,
                    method=copy_rows_to_postgres,
                )

                if logical_name and watermark_column and chunk_max_wm is not None:
                    upsert_watermark_state(
                        conn=conn,
                        tgt_schema=tgt_schema,
                        logical_name=logical_name,
                        target_table=table_name,
                        watermark_column=watermark_column,
                        max_watermark=chunk_max_wm,
                        batch_id=chunk_batch_id,
                        overwrite=False,
                    )
                    last_checkpoint_wm = chunk_max_wm

                if logical_name:
                    upsert_chunk_checkpoint(
                        conn=conn,
                        logical_name=logical_name,
                        target_table=table_name,
                        watermark_column=watermark_column,
                        chunk_max_wm=chunk_max_wm,
                        batch_id=chunk_batch_id or "BATCH_UNKNOWN",
                        chunk_rows=chunk_rows,
                        chunk_index=batch_idx,
                    )

            total_rows += chunk_rows
            if batch_idx == 1 or batch_idx % 10 == 0:
                logger.debug(
                    f"Batch #{batch_idx} commit bảng '{logical_name}': đã commit {chunk_rows:,} dòng "
                    f"(checkpoint: {str(chunk_max_wm)[:19] if chunk_max_wm else 'N/A'}, lũy kế: {total_rows:,} dòng)"
                )
    except Exception as exc:
        logger.debug(
            f"Rollback chunk #{batch_idx} bảng '{logical_name}' (batch_id={batch_id}, "
            f"committed_rows={total_rows:,}, last_wm={str(last_checkpoint_wm)[:19] if last_checkpoint_wm else 'N/A'}): {exc}"
        )
        raise ChunkLoadError(
            original_error=exc,
            batch_idx=batch_idx,
            committed_rows=total_rows,
            last_checkpoint_wm=last_checkpoint_wm,
        ) from exc

    return total_rows


def load_table(
    logical_name,
    actual_name,
    rule,
    chunk_stream,
    tgt_engine,
    tgt_schema=TGT_DB_SCHEMA,
    batch_id=None,
):
    rule = rule or {}
    target_table = rule.get("target_table") or actual_name
    strategy = rule.get("strategy", "cancel")
    t0 = time.time()

    logger.info(f"Bắt đầu nạp {logical_name} (nguồn: {actual_name}) -> {tgt_schema}.{target_table}")
    try:
        if rule.get("resolved_columns"):
            cols_to_sync = list(rule["resolved_columns"]) + ["_extracted_at", "_batch_id"]
            add_missing_target_columns(
                tgt_engine=tgt_engine,
                tgt_schema=tgt_schema,
                target_table=target_table,
                chunk_columns=cols_to_sync,
                source_columns_meta=rule.get("source_columns"),
            )

        loaded_rows = load_table_chunks(
            chunk_stream=chunk_stream,
            table_name=target_table,
            strategy=strategy,
            tgt_engine=tgt_engine,
            tgt_schema=tgt_schema,
            logical_name=logical_name,
            rule=rule,
            batch_id=batch_id,
        )
        elapsed = time.time() - t0
        logger.info(f"Đã nạp thành công {loaded_rows:,} dòng vào {tgt_schema}.{target_table} ({elapsed:.2f}s)")
        return {
            "source_table": actual_name,
            "target_table": f"{tgt_schema}.{target_table}",
            "strategy": strategy,
            "loaded_rows": loaded_rows,
            "elapsed_sec": round(elapsed, 2),
            "status": "SUCCESS",
        }
    except ChunkLoadError as cle:
        elapsed = time.time() - t0
        logger.exception(
            f"Nạp bảng '{logical_name}' ({tgt_schema}.{target_table}, strategy={strategy}, "
            f"batch_id={batch_id}) dừng tại chunk #{cle.batch_idx}. "
            f"Đã commit {cle.committed_rows:,} dòng "
            f"(watermark: {str(cle.last_checkpoint_wm)[:19] if cle.last_checkpoint_wm else 'N/A'})."
        )
        return {
            "source_table": actual_name,
            "target_table": f"{tgt_schema}.{target_table}",
            "strategy": strategy,
            "loaded_rows": cle.committed_rows,
            "elapsed_sec": round(elapsed, 2),
            "status": f"FAILED_AT_CHUNK_{cle.batch_idx} ({cle.original_error})",
        }
    except Exception as exc:
        elapsed = time.time() - t0
        logger.exception(
            f"Lỗi khi nạp bảng '{logical_name}' ({tgt_schema}.{target_table}, "
            f"strategy={strategy}, batch_id={batch_id}, loaded_rows=0)."
        )
        return {
            "source_table": actual_name,
            "target_table": f"{tgt_schema}.{target_table}",
            "strategy": strategy,
            "loaded_rows": 0,
            "elapsed_sec": round(elapsed, 2),
            "status": f"FAILED ({exc})",
        }
    finally:
        close = getattr(chunk_stream, "close", None)
        if callable(close):
            close()
