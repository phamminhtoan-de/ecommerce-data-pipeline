from sqlalchemy import text

from src.config.settings import (
    CHECKPOINT_SCHEMA,
    CHECKPOINT_TABLE,
    CHUNK_LOG_TABLE,
    EXTRACT_PIPELINE_RULES,
    TGT_DB_SCHEMA,
)
from src.core import get_logger

logger = get_logger(__name__)


def init_checkpoint_manager(tgt_engine):
    create_sql = text(
        f"""
        CREATE SCHEMA IF NOT EXISTS "{CHECKPOINT_SCHEMA}";

        CREATE TABLE IF NOT EXISTS "{CHECKPOINT_SCHEMA}"."{CHECKPOINT_TABLE}" (
            logical_name     VARCHAR(50) PRIMARY KEY,
            target_table     VARCHAR(100) NOT NULL,
            watermark_column VARCHAR(100),
            last_checkpoint  VARCHAR(50) NOT NULL,
            last_batch_id    VARCHAR(64),
            committed_rows   BIGINT DEFAULT 0,
            status           VARCHAR(20) DEFAULT 'IN_PROGRESS',
            updated_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        CREATE TABLE IF NOT EXISTS "{CHECKPOINT_SCHEMA}"."{CHUNK_LOG_TABLE}" (
            batch_id         VARCHAR(64) NOT NULL,
            logical_name     VARCHAR(50) NOT NULL,
            chunk_index      INTEGER NOT NULL,
            chunk_rows       BIGINT NOT NULL,
            chunk_max_wm     VARCHAR(50),
            status           VARCHAR(20) DEFAULT 'COMPLETED',
            committed_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (batch_id, logical_name, chunk_index)
        );
        """
    )
    with tgt_engine.begin() as conn:
        conn.execute(create_sql)
    logger.debug(f"Đã sẵn sàng bảng quản trị checkpoint '{CHECKPOINT_SCHEMA}.{CHECKPOINT_TABLE}'.")


def get_active_checkpoints(tgt_engine):
    checkpoints = {}
    try:
        with tgt_engine.connect() as conn:
            query = text(
                f"""
                SELECT logical_name, target_table, watermark_column,
                       last_checkpoint, last_batch_id, committed_rows, status
                FROM "{CHECKPOINT_SCHEMA}"."{CHECKPOINT_TABLE}";
                """
            )
            for row in conn.execute(query).mappings():
                checkpoints[row["logical_name"]] = {
                    "last_checkpoint": str(row["last_checkpoint"])[:19] if row.get("last_checkpoint") else None,
                    "target_table": row.get("target_table"),
                    "watermark_column": row.get("watermark_column"),
                    "committed_rows": int(row.get("committed_rows") or 0),
                    "status": row.get("status", "COMPLETED"),
                    "last_batch_id": row.get("last_batch_id"),
                }
    except Exception as e:
        logger.warning(f"Không thể đọc checkpoint từ '{CHECKPOINT_SCHEMA}': {e}")

    return checkpoints


def record_chunk_checkpoint_in_tx(
    conn,
    logical_name,
    target_table,
    watermark_column,
    chunk_max_wm,
    batch_id,
    chunk_rows,
    chunk_index=1,
):
    checkpoint_val = str(chunk_max_wm)[:19] if chunk_max_wm is not None else "CHUNK_COMMITTED"
    upsert_sql = text(
        f"""
        INSERT INTO "{CHECKPOINT_SCHEMA}"."{CHECKPOINT_TABLE}"
            (logical_name, target_table, watermark_column, last_checkpoint,
             last_batch_id, committed_rows, status, updated_at)
        VALUES
            (:logical_name, :target_table, :watermark_column, :last_checkpoint,
             :last_batch_id, :committed_rows, 'IN_PROGRESS', CURRENT_TIMESTAMP)
        ON CONFLICT (logical_name) DO UPDATE SET
            target_table = EXCLUDED.target_table,
            watermark_column = EXCLUDED.watermark_column,
            last_checkpoint = EXCLUDED.last_checkpoint,
            last_batch_id = EXCLUDED.last_batch_id,
            committed_rows = "{CHECKPOINT_SCHEMA}"."{CHECKPOINT_TABLE}".committed_rows + EXCLUDED.committed_rows,
            status = 'IN_PROGRESS',
            updated_at = CURRENT_TIMESTAMP;
        """
    )
    conn.execute(
        upsert_sql,
        {
            "logical_name": logical_name,
            "target_table": target_table,
            "watermark_column": watermark_column,
            "last_checkpoint": checkpoint_val,
            "last_batch_id": batch_id,
            "committed_rows": chunk_rows,
        },
    )

    chunk_log_sql = text(
        f"""
        INSERT INTO "{CHECKPOINT_SCHEMA}"."{CHUNK_LOG_TABLE}"
            (batch_id, logical_name, chunk_index, chunk_rows, chunk_max_wm, status, committed_at)
        VALUES
            (:batch_id, :logical_name, :chunk_index, :chunk_rows, :chunk_max_wm, 'COMPLETED', CURRENT_TIMESTAMP)
        ON CONFLICT (batch_id, logical_name, chunk_index) DO UPDATE SET
            chunk_rows = EXCLUDED.chunk_rows,
            chunk_max_wm = EXCLUDED.chunk_max_wm,
            status = 'COMPLETED',
            committed_at = CURRENT_TIMESTAMP;
        """
    )
    conn.execute(
        chunk_log_sql,
        {
            "batch_id": batch_id,
            "logical_name": logical_name,
            "chunk_index": chunk_index or 1,
            "chunk_rows": chunk_rows,
            "chunk_max_wm": checkpoint_val,
        },
    )


def reset_table_checkpoint_for_new_batch(tgt_engine, logical_name, target_table, watermark_col, batch_id):
    with tgt_engine.begin() as conn:
        conn.execute(
            text(
                f"""
                INSERT INTO "{CHECKPOINT_SCHEMA}"."{CHECKPOINT_TABLE}"
                    (logical_name, target_table, watermark_column, last_checkpoint, last_batch_id, committed_rows, status, updated_at)
                VALUES
                    (:logical_name, :target_table, :wm_col, 'INIT', :batch_id, 0, 'IN_PROGRESS', CURRENT_TIMESTAMP)
                ON CONFLICT (logical_name) DO UPDATE SET
                    status = 'IN_PROGRESS',
                    last_batch_id = :batch_id,
                    committed_rows = 0,
                    updated_at = CURRENT_TIMESTAMP;
                """
            ),
            {
                "logical_name": logical_name,
                "target_table": target_table,
                "wm_col": watermark_col,
                "batch_id": batch_id,
            },
        )


def mark_all_checkpoints_completed(tgt_engine, pipeline_stats, batch_id):
    with tgt_engine.begin() as conn:
        for logical_name, stat in pipeline_stats.items():
            if stat.get("status") == "SUCCESS":
                conn.execute(
                    text(
                        f"""
                        UPDATE "{CHECKPOINT_SCHEMA}"."{CHECKPOINT_TABLE}"
                        SET status = 'COMPLETED',
                            last_batch_id = :batch_id,
                            updated_at = CURRENT_TIMESTAMP
                        WHERE logical_name = :logical_name;
                        """
                    ),
                    {"batch_id": batch_id, "logical_name": logical_name},
                )
    logger.info(f"Đã đánh dấu checkpoint COMPLETED cho batch '{batch_id}'.")


def get_watermark_states(tgt_engine, tgt_schema=TGT_DB_SCHEMA, target_tables=None):
    rules = {
        name: rule for name, rule in EXTRACT_PIPELINE_RULES.items()
        if rule.get("watermark_column") and (target_tables is None or name in target_tables)
    }
    if not rules:
        return {}
    watermark_states = {}
    try:
        with tgt_engine.connect() as conn:
            rows = conn.execute(
                text(f'SELECT logical_name, last_watermark FROM "{tgt_schema}"."_etl_watermarks";')
            ).mappings()
            for row in rows:
                if row["logical_name"] in rules and row.get("last_watermark") is not None:
                    watermark_states[row["logical_name"]] = str(row["last_watermark"])[:19]

            for logical_name, rule in rules.items():
                wm_col = rule["watermark_column"]
                target_table = rule.get("target_table")
                if not target_table or logical_name in watermark_states:
                    continue

                max_val = conn.execute(
                    text(f'SELECT MAX("{wm_col}") FROM "{tgt_schema}"."{target_table}";')
                ).scalar()
                if max_val is not None:
                    watermark_states[logical_name] = str(max_val)[:19]
    except Exception as e:
        logger.warning(f"Chưa thể đọc mốc watermark từ '{tgt_schema}' ({e}) -> Sẽ dùng mốc mặc định.")

    if watermark_states:
        logger.info(f"Đã đọc mốc watermark từ Target DB: {watermark_states}")
    else:
        logger.info("Chưa có mốc watermark trước đó trên Target DB (sẽ dùng default_start_watermark nếu chạy incremental).")
    return watermark_states


def upsert_watermark_state(
    conn,
    tgt_schema,
    logical_name,
    target_table,
    watermark_column,
    max_watermark,
    batch_id=None,
    overwrite=False,
):
    if overwrite:
        watermark_update_clause = "last_watermark = EXCLUDED.last_watermark,"
    else:
        watermark_update_clause = (
            f'last_watermark = GREATEST("{tgt_schema}"."_etl_watermarks".last_watermark, EXCLUDED.last_watermark),'
        )

    upsert_sql = text(
        f"""
        INSERT INTO "{tgt_schema}"."_etl_watermarks"
            (logical_name, target_table, watermark_column, last_watermark, last_batch_id, updated_at)
        VALUES
            (:logical_name, :target_table, :watermark_column, :last_watermark, :last_batch_id, CURRENT_TIMESTAMP)
        ON CONFLICT (logical_name) DO UPDATE SET
            target_table = EXCLUDED.target_table,
            watermark_column = EXCLUDED.watermark_column,
            {watermark_update_clause}
            last_batch_id = EXCLUDED.last_batch_id,
            updated_at = CURRENT_TIMESTAMP;
        """
    )
    conn.execute(
        upsert_sql,
        {
            "logical_name": logical_name,
            "target_table": target_table,
            "watermark_column": watermark_column,
            "last_watermark": str(max_watermark)[:19],
            "last_batch_id": batch_id,
        },
    )


def save_pipeline_run_history(tgt_engine, tgt_schema, batch_id, pipeline_stats):
    if not tgt_engine or not pipeline_stats:
        return
    try:
        insert_sql = text(
            f"""
            INSERT INTO "{tgt_schema}"."_etl_run_history"
                (batch_id, logical_name, source_table, target_table, strategy, loaded_rows, elapsed_sec, status, recorded_at)
            VALUES
                (:batch_id, :logical_name, :source_table, :target_table, :strategy, :loaded_rows, :elapsed_sec, :status, CURRENT_TIMESTAMP)
            ON CONFLICT (batch_id, logical_name) DO UPDATE SET
                source_table = EXCLUDED.source_table,
                target_table = EXCLUDED.target_table,
                strategy = EXCLUDED.strategy,
                loaded_rows = EXCLUDED.loaded_rows,
                elapsed_sec = EXCLUDED.elapsed_sec,
                status = EXCLUDED.status,
                recorded_at = CURRENT_TIMESTAMP;
            """
        )
        with tgt_engine.begin() as conn:
            for logical_name, stat in pipeline_stats.items():
                conn.execute(
                    insert_sql,
                    {
                        "batch_id": batch_id,
                        "logical_name": logical_name,
                        "source_table": stat.get("source_table"),
                        "target_table": stat.get("target_table"),
                        "strategy": str(stat.get("strategy", "")),
                        "loaded_rows": int(stat.get("loaded_rows", 0)),
                        "elapsed_sec": float(stat.get("elapsed_sec", 0.0)),
                        "status": str(stat.get("status", "UNKNOWN")),
                    },
                )
        logger.info(f"Đã lưu thống kê vận hành batch '{batch_id}' vào '{tgt_schema}._etl_run_history'.")
    except Exception as e:
        logger.warning(f"Chưa thể lưu lịch sử chạy vào '{tgt_schema}._etl_run_history': {e}")
