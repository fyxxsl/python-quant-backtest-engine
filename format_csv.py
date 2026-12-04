import pandas as pd

df = pd.read_csv('trade_details.csv')
out = '# 回测交易明细\n\n'
for t in df['Ticker'].unique():
    tdf = df[df['Ticker'] == t].copy()
    tdf['PnL_Pct'] = tdf['PnL_Pct'].apply(lambda x: f"{x*100:.2f}%")
    tdf['Buy_Date'] = tdf['Buy_Date'].astype(str).str.slice(4, 12)  # MMDDHHMM
    tdf['Sell_Date'] = tdf['Sell_Date'].astype(str).str.slice(4, 12)
    out += f'\n### {t}\n'
    out += tdf[['Buy_Date', 'Buy_Price', 'Buy_Reason', 'Sell_Date', 'Sell_Price', 'Sell_Reason', 'PnL_Pct', 'Is_Win']].to_markdown(index=False) + '\n\n'

with open('trade_details.md', 'w', encoding='utf-8') as f:
    f.write(out)
