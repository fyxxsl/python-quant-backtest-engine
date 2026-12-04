import os
import sqlite3
import duckdb
import threading
from contextlib import contextmanager
from typing import Generator

DB_PATH = os.path.join(os.path.dirname(__file__), "data.db")

# 1. 引擎初始化阶段执行一次：持久化 WAL 与异步刷盘设置
def _init_sqlite_pragma():
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute('PRAGMA journal_mode=WAL;')
        # 配合 WAL，降低 fsync 频率，提升 10x 写入吞吐量
        conn.execute('PRAGMA synchronous=NORMAL;')

_init_sqlite_pragma()

# 2. 线程本地存储：解决多线程环境下的连接复用与线程隔离
_local_db_pool = threading.local()

@contextmanager
def get_db_connection() -> Generator[sqlite3.Connection, None, None]:
    """
    长连接复用机制。同一线程内重复调用不产生 connect 开销。
    """
    if not hasattr(_local_db_pool, "conn"):
        # 首次调用创建连接并常驻内存，timeout 处理 SQLite 层面的并发写锁竞争
        _local_db_pool.conn = sqlite3.connect(DB_PATH, timeout=10.0, check_same_thread=False)
        # 提高读取字典结构数据的便利性
        _local_db_pool.conn.row_factory = sqlite3.Row
    
    try:
        yield _local_db_pool.conn
        # 外部业务完成调用后，自动提交事务
        _local_db_pool.conn.commit()
    except Exception:
        # 发生异常自动回滚，保护账本数据防脏写
        _local_db_pool.conn.rollback()
        raise


@contextmanager
def get_duckdb_sqlite_conn(db_path: str = DB_PATH) -> Generator[duckdb.DuckDBPyConnection, None, None]:
    """
    分析读取引擎 (OLAP) 专用连接。
    利用 DuckDB 以外挂形式读取 SQLite，强制只读。
    """
    conn = duckdb.connect()
    try:
        # 强制 TYPE SQLITE 与 READ_ONLY，物理阻断锁竞争
        conn.execute(f"ATTACH '{db_path}' AS sqlite_db (TYPE SQLITE, READ_ONLY);")
        yield conn
    finally:
        conn.close()

if __name__ == "__main__":
    def main():
        # 1. 基础建表与自动 Commit 测试
        print("[测试 1] 基础建表与写入 (自动 Commit)...")
        with get_db_connection() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS position_mock (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ticker TEXT,
                    shares INTEGER
                )
            """)
            conn.execute("DELETE FROM position_mock")  # 清理旧脏数据
            conn.execute("INSERT INTO position_mock (ticker, shares) VALUES ('159995.SZ', 1000)")
        
        with get_db_connection() as conn:
            row = conn.execute("SELECT * FROM position_mock WHERE ticker='159995.SZ'").fetchone()
            print(f"-> 写入验证: 标的={row['ticker']}, 数量={row['shares']}")

        # 2. 事务异常回滚测试 (Auto Rollback)
        print("\n[测试 2] 异常阻断与回滚...")
        try:
            with get_db_connection() as conn:
                conn.execute("INSERT INTO position_mock (ticker, shares) VALUES ('515880.SH', 500)")
                print("-> 故意触发异常前，执行了 INSERT")
                raise RuntimeError("模拟内存分配或业务路由崩溃")
        except RuntimeError as e:
            print(f"-> 成功捕获异常: {e}")
            
        with get_db_connection() as conn:
            row = conn.execute("SELECT * FROM position_mock WHERE ticker='515880.SH'").fetchone()
            print(f"-> 脏读防护验证: {'成功回滚 (未查到数据)' if row is None else '失败 (查到脏数据)'}")

        # 3. 多线程并发写 (验证 WAL 与 Thread-Local 连接池不互斥)
        print("\n[测试 3] 多线程高并发写入测试 (5个子线程)...")
        def worker(tid: int):
            with get_db_connection() as conn:
                conn.execute("INSERT INTO position_mock (ticker, shares) VALUES (?, ?)", (f"T_MOCK_{tid}", tid * 100))
                
        threads = [threading.Thread(target=worker, args=(i,)) for i in range(1, 6)]
        for t in threads: t.start()
        for t in threads: t.join()

        with get_db_connection() as conn:
            count = conn.execute("SELECT COUNT(*) as cnt FROM position_mock").fetchone()['cnt']
            print(f"-> 并发落盘总数 (应为6): {count}")

    main()