import os
import logging
import sqlite3
import datetime
from db_core import get_db_connection, DB_PATH

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger("InitPortfolio")

PORTFOLIO_CONFIG: dict[str, float] = {
    "159995.SZ": 100000.0,
    "159558.SZ": 100000.0,
    "515880.SH": 100000.0,
}

def init_portfolio() -> None:
    logger.info("开始强制重置标的仓位与资金池...")
    
    with get_db_connection() as conn:
        conn.execute('''
            CREATE TABLE IF NOT EXISTS position_manager (
                ticker TEXT PRIMARY KEY,
                available_shares INTEGER DEFAULT 0,
                locked_shares INTEGER DEFAULT 0,
                last_buy_date TEXT,
                tranche_count INTEGER,
                avg_cost REAL DEFAULT 0.0,
                max_roi REAL DEFAULT 0.0,
                allocated_cash REAL DEFAULT 100000.0,
                last_update_time TEXT
            )
        ''')
        
        # 兼容性字段补全
        for column_def in ["allocated_cash REAL DEFAULT 100000.0", "last_update_time TEXT"]:
            try:
                conn.execute(f"ALTER TABLE position_manager ADD COLUMN {column_def}")
            except sqlite3.OperationalError:
                pass
        
        now_str: str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        for ticker, init_cash in PORTFOLIO_CONFIG.items():
            # 使用 INSERT OR REPLACE 进行物理级数据覆写，强制清零仓位、成本、网格档位与最大收益率
            conn.execute('''
                INSERT OR REPLACE INTO position_manager 
                (ticker, available_shares, locked_shares, last_buy_date, tranche_count, avg_cost, max_roi, allocated_cash, last_update_time)
                VALUES (?, 0, 0, NULL, 0, 0.0, 0.0, ?, ?)
            ''', (ticker, init_cash, now_str))
            
            logger.info(f"[{ticker}] 仓位已清零，重置初始资金池: {init_cash} 元")

    # 注: db_core.py 的 context manager 已包含自动 commit，此处无需多余的 conn.commit()
    logger.info("系统初始化/重置完毕！")

if __name__ == "__main__":
    init_portfolio()