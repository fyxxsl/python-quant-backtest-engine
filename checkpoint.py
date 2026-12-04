import os
import sqlite3

# 连接数据库
conn = sqlite3.connect(os.getenv("QUANT_DB_PATH", "./data/backtest_state.db"))

# 查询当前条数
count = conn.execute('SELECT COUNT(*) FROM market_data').fetchone()[0]
print(f"合并前数据行数: {count}")

# 强制执行 checkpoint 将 wal 模式中的数据写入主 .db 文件
conn.execute('PRAGMA wal_checkpoint(TRUNCATE);')

# 再次查询确认
count2 = conn.execute('SELECT COUNT(*) FROM market_data').fetchone()[0]
print(f"合并后数据行数: {count2}")
print("WAL 文件已合并到主文件！现在在客户端刷新应该能看到最新数据了。")

conn.close()
