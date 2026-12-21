"""Build retail.db from UCI Online Retail II (both sheets)."""
import pandas as pd, sqlite3, sys
src = sys.argv[1] if len(sys.argv) > 1 else "online_retail_II.xlsx"
df = pd.concat(pd.read_excel(src, sheet_name=None).values(), ignore_index=True)
df.columns = ["invoice","stock_code","description","quantity","invoice_date","price","customer_id","country"]
df["invoice"] = df["invoice"].astype(str); df["stock_code"] = df["stock_code"].astype(str)
df["invoice_date"] = pd.to_datetime(df["invoice_date"]).dt.strftime("%Y-%m-%d %H:%M:%S")
df["customer_id"] = df["customer_id"].astype("Int64")
canc = df["invoice"].str.startswith("C")
sales = df[~canc & (df.quantity > 0) & (df.price > 0) & df.stock_code.str.match(r"^\d")].drop_duplicates().copy()
ret = df[canc & (df.quantity < 0) & df.stock_code.str.match(r"^\d")].copy()   # as in v1: no de-duplication
for d in (sales, ret): d["revenue"] = (d.quantity * d.price).round(2)
con = sqlite3.connect("retail.db")
sales.to_sql("sales", con, index=False, if_exists="replace"); ret.to_sql("returns", con, index=False, if_exists="replace")
con.execute("CREATE INDEX IF NOT EXISTS i_s_date ON sales(invoice_date)")
con.execute("CREATE INDEX IF NOT EXISTS i_r_date ON returns(invoice_date)")
con.commit(); print(len(df), len(sales), len(ret))
