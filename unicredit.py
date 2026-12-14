import os
import sys
import time

import pandas as pd
import requests


BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CSV_PATH = os.path.join(BASE_DIR, "unicredit.csv")

UNICREDIT_HOME = "https://www.unicreditinvest.rs/"
UNICREDIT_API = "https://www.unicreditinvest.rs/api/fund"
PAGE_SIZE = 25

COLUMNS = ["Post_Date", "Sklad", "Amount", "PricePerUnit", "Num"]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "sl-SI,sl;q=0.9,en-US;q=0.8,en;q=0.7,sr;q=0.6",
    "Referer": UNICREDIT_HOME,
    "Origin": "https://www.unicreditinvest.rs",
}


def api_params(page_num):
    return {
        "pagination[page]": page_num,
        "pagination[pageSize]": PAGE_SIZE,
        "populate[heroImage]": "true",
        "populate[documents][populate][document]": "true",
        "populate[dailyValues]": "true",
    }


def fetch_page(session, page_num, retries=3, timeout=60):
    for attempt in range(1, retries + 1):
        try:
            resp = session.get(UNICREDIT_API, params=api_params(page_num), timeout=timeout)
            print(f"API stran {page_num}: status {resp.status_code} (poskus {attempt})")

            if resp.status_code == 403:
                print("Dostop zavrnjen (403). Začetek odgovora:")
                print(resp.text[:300])
                return None  # ponavljanje pri blokadi nima smisla

            resp.raise_for_status()
            return resp.json()

        except requests.exceptions.RequestException as e:
            print(f"Napaka pri HTTP zahtevi: {e}")
        except ValueError as e:
            print(f"Odgovor ni JSON: {e}")

        time.sleep(5)

    return None


def unwrap(obj):
    """Podpora za Strapi v4 (data/attributes) in v5 (ploščat format)."""
    if isinstance(obj, dict) and isinstance(obj.get("attributes"), dict):
        out = dict(obj["attributes"])
        out.setdefault("id", obj.get("id"))
        return out
    return obj


def get_daily_values(item):
    dv = item.get("dailyValues") or []
    if isinstance(dv, dict):
        dv = dv.get("data") or []
    return [unwrap(x) for x in dv]


def item_to_df(item):
    item = unwrap(item)
    sklad = item.get("name", "UNKNOWN")
    daily_values = get_daily_values(item)

    if not daily_values:
        print(f"Ni dailyValues za {sklad}")
        return pd.DataFrame(columns=COLUMNS)

    df = pd.DataFrame(daily_values)
    for col in ["date", "netAssets", "priceRSD"]:
        if col not in df.columns:
            df[col] = None

    df["Sklad"] = sklad
    # Samo YYYY-MM-DD, da časovni pas ne premakne datuma
    df["Post_Date"] = pd.to_datetime(df["date"].astype(str).str[:10], errors="coerce")
    df["Amount"] = pd.to_numeric(df["netAssets"], errors="coerce")
    df["PricePerUnit"] = pd.to_numeric(df["priceRSD"], errors="coerce")
    df["Num"] = df["Amount"] / df["PricePerUnit"].where(df["PricePerUnit"] != 0)

    df = df[COLUMNS].dropna(subset=["Post_Date"]).sort_values("Post_Date")
    print(f"{sklad}: prebranih vrstic {len(df)}")
    return df


def fetch_unicredit_all():
    session = requests.Session()
    session.headers.update(HEADERS)

    # Najprej domača stran, da dobimo morebitne piškotke
    try:
        home = session.get(UNICREDIT_HOME, timeout=60)
        print(f"Domača stran: status {home.status_code}")
    except requests.exceptions.RequestException as e:
        print(f"Domača stran ni dosegljiva: {e}")

    all_frames = []
    page_num, page_count = 1, 1

    while page_num <= page_count:
        payload = fetch_page(session, page_num)
        if not payload:
            print(f"NAPAKA: ni podatkov za stran {page_num}")
            break

        for item in payload.get("data", []):
            df = item_to_df(item)
            if not df.empty:
                all_frames.append(df)

        pagination = payload.get("meta", {}).get("pagination", {})
        page_count = pagination.get("pageCount", 1) or 1
        page_num += 1

    if not all_frames:
        return pd.DataFrame(columns=COLUMNS)

    return (
        pd.concat(all_frames, ignore_index=True)
        .drop_duplicates(subset=["Sklad", "Post_Date"], keep="last")
        .sort_values(["Sklad", "Post_Date"])
        .reset_index(drop=True)
    )


def main():
    print("=== UNICREDIT START ===")
    df = fetch_unicredit_all()

    if df.empty:
        # Ne prepišemo obstoječega CSV in označimo napako v GitHub Actions
        print("NAPAKA: nobenih podatkov ni bilo pridobljenih.")
        sys.exit(1)

    df.to_csv(CSV_PATH, index=False, encoding="utf-8-sig")
    print(f"\nCSV shranjen: {CSV_PATH}")
    print(f"Skupaj vrstic: {len(df)}")
    print("=== UNICREDIT DONE ===")


if __name__ == "__main__":
    main()
