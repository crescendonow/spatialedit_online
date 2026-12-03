import os
import sys
from pathlib import Path
from dotenv import load_dotenv
import psycopg2
from psycopg2.extras import execute_batch
import pyogrio
import geopandas as gpd
from shapely.geometry import MultiPolygon, Polygon, MultiLineString, LineString, MultiPoint, Point

ENV_PATH = Path(__file__).resolve().parent.parent / ".env"
load_dotenv(dotenv_path=ENV_PATH)

DATA_DIR = Path(os.getenv("DATA_DIR", r"D:\Internship\5511011_zone9\b5511011_step"))
CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", "500"))
TARGET_SRID = int(os.getenv("TARGET_SRID", "4326"))


def normalize_geom_type(geom_series):
    types = {g.geom_type for g in geom_series.dropna()}
    if not types:
        return "GEOMETRY"
    if any(t in ("Polygon", "MultiPolygon") for t in types):
        return "MULTIPOLYGON"
    if any(t in ("LineString", "MultiLineString") for t in types):
        return "MULTILINESTRING"
    if any(t in ("Point", "MultiPoint") for t in types):
        return "MULTIPOINT"
    return "GEOMETRY"


def ensure_multi(geom, target_type):
    if geom is None or geom.is_empty:
        return None
    if target_type == "MULTIPOLYGON" and isinstance(geom, Polygon):
        return MultiPolygon([geom])
    if target_type == "MULTILINESTRING" and isinstance(geom, LineString):
        return MultiLineString([geom])
    if target_type == "MULTIPOINT" and isinstance(geom, Point):
        return MultiPoint([geom])
    return geom


def pg_col_type(dtype):
    s = str(dtype).lower()
    if "int64" in s or "int32" in s:
        return "BIGINT"
    if "int" in s:
        return "INTEGER"
    if "float" in s or "double" in s:
        return "DOUBLE PRECISION"
    if "bool" in s:
        return "BOOLEAN"
    return "TEXT"


def build_row(row, attr_cols, geom_col, target_geom_type):
    vals = []
    for col in attr_cols:
        val = row[col]
        vals.append(None if val is None or (isinstance(val, float) and val != val) else val)
    geom = ensure_multi(row[geom_col], target_geom_type)
    wkt = geom.wkt if geom is not None and not geom.is_empty else None
    vals.append(wkt)
    return tuple(vals)


def reconnect():
    load_dotenv(dotenv_path=ENV_PATH, override=True)
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        raise RuntimeError("ไม่พบ DATABASE_URL ใน environment หรือไฟล์ .env")
    print("กำลังเชื่อมต่อฐานข้อมูล (timeout 15s)...")
    return psycopg2.connect(db_url, connect_timeout=15)


def import_gpkg(conn, gpkg_path: Path):
    layers = pyogrio.list_layers(gpkg_path)
    if layers is None or len(layers) == 0:
        print(f"[SKIP] ไม่พบ layer ใน {gpkg_path.name}")
        return conn

    layer_name = layers[0][0]
    table = gpkg_path.stem.replace("b5511011_", "")
    print(f"[START] กำลังอ่าน {gpkg_path.name} ...")
    gdf = gpd.read_file(gpkg_path, layer=layer_name)
    total = len(gdf)
    print(f"[LOADED] {total} แถว จาก {gpkg_path.name} -> ตาราง '{table}'")

    if gdf.crs is not None and gdf.crs.to_epsg() != TARGET_SRID:
        gdf = gdf.to_crs(epsg=TARGET_SRID)

    geom_col = gdf.geometry.name
    attr_cols = [c for c in gdf.columns if c != geom_col]
    geom_type = normalize_geom_type(gdf.geometry)

    col_defs = ", ".join(f'"{c}" {pg_col_type(gdf[c].dtype)}' for c in attr_cols)
    placeholders = ", ".join(["%s"] * len(attr_cols) + ["ST_GeomFromText(%s, %s)"])
    insert_col_list = ", ".join([f'"{c}"' for c in attr_cols] + ['"geom"'])
    insert_sql = f'INSERT INTO "{table}" ({insert_col_list}) VALUES ({placeholders});'

    with conn.cursor() as cur:
        cur.execute("CREATE EXTENSION IF NOT EXISTS postgis;")
        #cur.execute(f'DROP TABLE IF EXISTS "{table}";')
        cur.execute(
            f'CREATE TABLE IF NOT EXISTS "{table}" (id SERIAL PRIMARY KEY, {col_defs}, "geom" GEOMETRY({geom_type}, {TARGET_SRID}));'
        )
        cur.execute(
            f'CREATE INDEX IF NOT EXISTS "idx_{table}_geom" ON "{table}" USING GIST ("geom");'
        )
        cur.execute(f'SELECT COUNT(*) FROM "{table}";')
        already_inserted = cur.fetchone()[0]
    conn.commit()

    if already_inserted >= total:
        print(f"[SKIP] {table} มีข้อมูลครบแล้ว ({already_inserted}/{total} แถว)")
        return conn

    if already_inserted > 0:
        print(f"[RESUME] {table} มีอยู่แล้ว {already_inserted} แถว -> ทำต่อจากแถวที่ {already_inserted}")

    inserted = already_inserted
    for start in range(already_inserted, total, CHUNK_SIZE):
        end = min(start + CHUNK_SIZE, total)
        chunk_gdf = gdf.iloc[start:end]
        rows = [
            build_row(row, attr_cols, geom_col, geom_type) + (TARGET_SRID,)
            for _, row in chunk_gdf.iterrows()
        ]

        while True:
            try:
                with conn.cursor() as cur:
                    execute_batch(cur, insert_sql, rows, page_size=50)
                conn.commit()
                break
            except psycopg2.OperationalError as e:
                print(f"  ! การเชื่อมต่อหลุด ({e}) กำลังเชื่อมใหม่และส่ง chunk ซ้ำ...")
                try:
                    conn.close()
                except Exception:
                    pass
                conn = reconnect()

        inserted += len(rows)
        print(f"  -> [{table}] commit แล้ว {inserted}/{total} แถว")

    return conn


def get_target_files(filter_arg: str | None):
    files = sorted(DATA_DIR.glob("*.gpkg"))
    if filter_arg:
        key = filter_arg.lower()
        files = [f for f in files if key in f.stem.lower()]
    return files


def main():
    filter_arg = sys.argv[1] if len(sys.argv) > 1 else None
    files = get_target_files(filter_arg)
    if not files:
        print(f"ไม่พบไฟล์ .gpkg ใน {DATA_DIR}" + (f" ที่ตรงกับ '{filter_arg}'" if filter_arg else ""))
        return

    conn = reconnect()
    try:
        for f in files:
            conn = import_gpkg(conn, f)
    finally:
        try:
            conn.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()