"""Simulated operational database (SQLite stands in for Azure SQL). Supports inserts, updates,
soft deletes, customer attribute changes and optional schema drift, so incremental loads can be demonstrated."""
import random
import sqlite3
from datetime import datetime, timedelta

from pyspark.sql import types as T

from src.common import config

BASE = datetime(2025, 1, 1)
INITIAL_DAYS = 60
FMT = "%Y-%m-%d %H:%M:%S"
SEGMENTS = ["Residential", "Small Business", "Enterprise"]
CITIES = ["Winnipeg", "Brandon", "Steinbach", "Selkirk", "Portage la Prairie"]
FIRST = ["Alex", "Sam", "Priya", "Liam", "Noor", "Chen", "Maya", "Omar", "Ella", "Ravi"]
LAST = ["Smith", "Patel", "Nguyen", "Tremblay", "Singh", "Roy", "Okafor", "Kowalski", "Martin", "Li"]
TYPES = {"order_id": T.LongType(), "customer_id": T.LongType(), "order_date": T.TimestampType(),
         "order_total": T.DoubleType(), "is_deleted": T.BooleanType(), "modified_at": T.TimestampType()}
TS_COLS = {"order_date", "modified_at"}


def _con():
    return sqlite3.connect(config.SOURCE_DB)


def _fmt(dt):
    return dt.strftime(FMT)


def sim_now() -> datetime:
    con = _con()
    try:
        return datetime.strptime(con.execute("SELECT v FROM sim_state WHERE k='now'").fetchone()[0], FMT)
    finally:
        con.close()


def init(n_customers=2000, n_orders=20000, seed=42):
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    if config.SOURCE_DB.exists():
        config.SOURCE_DB.unlink()
    rng = random.Random(seed)
    con = _con()
    con.executescript("""
      CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, customer_name TEXT, email TEXT, city TEXT,
                              postal_code TEXT, segment TEXT, modified_at TEXT);
      CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER, order_date TEXT, order_total REAL,
                           status TEXT, is_deleted INTEGER DEFAULT 0, modified_at TEXT);
      CREATE INDEX ix_orders_modified ON orders(modified_at);
      CREATE TABLE sim_state (k TEXT PRIMARY KEY, v TEXT);""")
    t0 = _fmt(BASE)
    cust = []
    for i in range(1, n_customers + 1):
        first, last = rng.choice(FIRST), rng.choice(LAST)
        email = f"{first}.{last}{i}@example.com".lower() if rng.random() > 0.005 else "not-an-email"
        postal = f"R{rng.randint(2, 3)}{rng.choice('ABCEGHJ')} {rng.randint(1, 9)}{rng.choice('ABCEGHJ')}{rng.randint(1, 9)}"
        if rng.random() < 0.10:
            postal = postal.replace(" ", "").lower()      # messy casing/spacing, fixed in silver
        if rng.random() < 0.005:
            postal = "1234"                                # invalid, nulled in silver
        cust.append((i, f"{first} {last}", email, rng.choice(CITIES), postal, rng.choice(SEGMENTS), t0))
    con.executemany("INSERT INTO customers VALUES (?,?,?,?,?,?,?)", cust)
    orders = []
    for i in range(1, n_orders + 1):
        od = BASE + timedelta(days=rng.randrange(INITIAL_DAYS), seconds=rng.randrange(86400))
        total = round(rng.lognormvariate(4.2, 0.8), 2)
        cid = rng.randint(1, n_customers)
        r = rng.random()
        if r < 0.003:
            total = -total                                  # bad amount
        elif r < 0.006:
            cid = 900000 + rng.randint(0, 99)               # unknown customer
        elif r < 0.008:
            cid = None                                      # missing customer
        orders.append((i, cid, _fmt(od), total, rng.choice(["PLACED", "SHIPPED", "DELIVERED"]), 0, _fmt(od)))
    con.executemany("INSERT INTO orders VALUES (?,?,?,?,?,?,?)", orders)
    con.executemany("INSERT INTO sim_state VALUES (?,?)",
                    [("batch", "0"), ("now", _fmt(BASE + timedelta(days=INITIAL_DAYS)))])
    con.commit()
    con.close()


def apply_changes(new_orders=300, schema_drift=False) -> dict:
    """Simulate one day of source activity. Returns counts so tests/demos can verify the pipeline."""
    con = _con()
    batch = int(con.execute("SELECT v FROM sim_state WHERE k='batch'").fetchone()[0]) + 1
    now = datetime.strptime(con.execute("SELECT v FROM sim_state WHERE k='now'").fetchone()[0], FMT) + timedelta(days=1)
    rng = random.Random(1000 + batch)
    ids = [r[0] for r in con.execute("SELECT order_id FROM orders WHERE is_deleted=0")]
    rng.shuffle(ids)
    n_upd, n_del = int(len(ids) * 0.02), int(len(ids) * 0.005)
    upd, dele = ids[:n_upd], ids[n_upd:n_upd + n_del]
    con.executemany("UPDATE orders SET status=?, modified_at=? WHERE order_id=?",
                    [(rng.choice(["SHIPPED", "DELIVERED", "CANCELLED"]), _fmt(now), i) for i in upd])
    con.executemany("UPDATE orders SET is_deleted=1, modified_at=? WHERE order_id=?", [(_fmt(now), i) for i in dele])
    cols = [r[1] for r in con.execute("PRAGMA table_info(orders)")]
    if schema_drift and "channel" not in cols:
        con.execute("ALTER TABLE orders ADD COLUMN channel TEXT")
        cols.append("channel")
    max_id = con.execute("SELECT max(order_id) FROM orders").fetchone()[0]
    n_cust = con.execute("SELECT count(*) FROM customers").fetchone()[0]
    for k in range(new_orders):
        od = now + timedelta(seconds=rng.randrange(86400))
        row = {"order_id": max_id + 1 + k, "customer_id": rng.randint(1, n_cust), "order_date": _fmt(od),
               "order_total": round(rng.lognormvariate(4.2, 0.8), 2), "status": "PLACED",
               "is_deleted": 0, "modified_at": _fmt(od)}
        if "channel" in cols:
            row["channel"] = rng.choice(["web", "phone", "store"])
        con.execute(f"INSERT INTO orders ({','.join(row)}) VALUES ({','.join('?' * len(row))})", list(row.values()))
    chg = rng.sample(range(1, n_cust + 1), 25)
    for cid in chg:
        cur = con.execute("SELECT city, segment FROM customers WHERE customer_id=?", (cid,)).fetchone()
        city = rng.choice([c for c in CITIES if c != cur[0]])
        seg = rng.choice([s for s in SEGMENTS if s != cur[1]])
        con.execute("UPDATE customers SET city=?, segment=?, modified_at=? WHERE customer_id=?", (city, seg, _fmt(now), cid))
    con.execute("UPDATE sim_state SET v=? WHERE k='batch'", (str(batch),))
    con.execute("UPDATE sim_state SET v=? WHERE k='now'", (_fmt(now),))
    con.commit()
    con.close()
    return {"batch": batch, "updated": n_upd, "deleted": n_del, "new_orders": new_orders,
            "customers_changed": len(chg), "updated_ids": upd, "deleted_ids": dele, "changed_customer_ids": chg}


def read_source(spark, table, since=None):
    """Returns (DataFrame, max_modified_at_string). Local: SQLite. Databricks: JDBC to Azure SQL."""
    if config.ON_DATABRICKS:
        where = f" WHERE modified_at > '{since}'" if since else ""
        df = (spark.read.format("jdbc").option("url", config.JDBC_URL).option("user", config.JDBC_USER)
              .option("password", config.JDBC_PASSWORD).option("query", f"SELECT * FROM dbo.{table}{where}").load())
        mx = df.agg({"modified_at": "max"}).first()[0]
        return df, (mx.strftime(FMT) if mx else since)
    con = _con()
    cur = con.execute(f"SELECT * FROM {table}" + (" WHERE modified_at > ?" if since else ""), (since,) if since else ())
    cols = [d[0] for d in cur.description]
    raw = cur.fetchall()
    con.close()
    schema = T.StructType([T.StructField(c, TYPES.get(c, T.StringType()), True) for c in cols])
    rows = []
    for r in raw:
        out = []
        for c, v in zip(cols, r):
            if v is not None and c in TS_COLS:
                v = datetime.strptime(v, FMT)
            elif v is not None and c == "is_deleted":
                v = bool(v)
            elif v is not None and c in ("order_id", "customer_id"):
                v = int(v)
            out.append(v)
        rows.append(tuple(out))
    mx = max((r[cols.index("modified_at")] for r in raw), default=since)
    return spark.createDataFrame(rows, schema), mx
