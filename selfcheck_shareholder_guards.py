"""Offline self-check for the zero-row shareholder guards.

No network, no DB: IDX payloads and the supabase client are stubbed.
Run: python selfcheck_shareholder_guards.py
"""
import sys
import types

# --- stub deps this sandbox env lacks, so main.py imports -----------------------
def _mod(name, **attrs):
    m = types.ModuleType(name)
    for k, v in attrs.items():
        setattr(m, k, v)
    sys.modules[name] = m


class _Limiter:
    def __init__(self, *a, **k):
        pass

    def __call__(self, f):
        return f


class _LimiterMixin:
    def __init__(self, *a, **k):
        self.limiter = None
        self.bucket_class = None


_mod("yfinance")
_mod("bs4", BeautifulSoup=object)
_mod("ratelimit", limits=lambda *a, **k: (lambda f: f))
_mod(
    "pyrate_limiter",
    Duration=type("Duration", (), {"SECOND": 1}),
    Limiter=_Limiter,
    RequestRate=lambda *a, **k: None,
)
_mod("requests_ratelimiter", LimiterMixin=_LimiterMixin, MemoryQueueBucket=object)
_mod("translators", translate_text=lambda *a, **k: "")
_mod(
    "fuzzywuzzy",
    fuzz=types.SimpleNamespace(ratio=lambda a, b: 100, WRatio=lambda a, b: 100),
    process=types.SimpleNamespace(extractOne=lambda *a, **k: (None, 0)),
)

from mappings import has_shareholder_data  # noqa: E402

GOTO_ROW = {"Jumlah": 0.0, "Persentase": 0.0, "Nama": "Masyarakat Non Warkat",
            "Kategori": "Masyarakat Non Warkat", "Pengendali": False}
BBCA_ROW = {"Jumlah": 51859707978.0, "Persentase": 42.068, "Nama": "Masyarakat Non Warkat",
            "Kategori": "Masyarakat Non Warkat", "Pengendali": False}

# 1. helper
assert not has_shareholder_data([GOTO_ROW]), "zero placeholder must read as no data"
assert has_shareholder_data([BBCA_ROW])
assert has_shareholder_data([{"Jumlah": 5, "Persentase": 0}]), "amount-only is recoverable"
assert not has_shareholder_data([])
assert not has_shareholder_data(None)
assert has_shareholder_data([{"name": "Public", "share_percentage": 0.4834}])

# 2. shareholders_scraper: zero payload -> None (symbol never reaches the CSV/DB write)
import shareholders_scraper as hs  # noqa: E402

hs.fetch_url_proxy = lambda url: {"ResultCount": 1, "PemegangSaham": [GOTO_ROW]}
assert hs.get_new_shareholders_data("GOTO", None, {}, {}) == (None, None, None, False, False)

hs.fetch_url_proxy = lambda url: {"ResultCount": 1, "PemegangSaham": [BBCA_ROW],
                                  "Direktur": [], "Komisaris": []}


class _ScraperClient:
    class _T:
        def select(self, *a, **k):
            return self

        def eq(self, *a, **k):
            return self

        def execute(self):
            return types.SimpleNamespace(data=[{"symbol": "BBCA.JK",
                                                 "directors": [], "comissioners": []}])

    def table(self, name):
        return self._T()


out = hs.get_new_shareholders_data("BBCA", _ScraperClient(), {}, {})
assert out[0] is not None and len(out[0]) == 1, "real payload still parses"

import pandas as pd  # noqa: E402


# 2b. empty cleaned frame -> symbol never reaches the CSV the DB write reads
import json as _json  # noqa: E402
import os as _os  # noqa: E402
import tempfile  # noqa: E402

_real = hs.get_new_shareholders_data
hs.get_new_shareholders_data = lambda *a, **k: (pd.DataFrame(), None, None, False, False)
_tmp = tempfile.mkdtemp()
hs.DATA_DIR = _tmp
hs.get_shareholder_data(symbol_list=["GOTO"], supabase=None,
                        ticker_map_standardize={}, ticker_map_original={})
assert "GOTO.JK" not in set(pd.read_csv(_os.path.join(_tmp, "shareholders_data.csv"))["symbol"])
assert _json.load(open(_os.path.join(_tmp, "failed_data.json")))[0]["ticker"] == "GOTO"
hs.get_new_shareholders_data = _real

# 3. main.py: mixed batch must not crash and must keep the stored value
import main as mn  # noqa: E402

cleaner = mn.OwnershipCleaner()
mixed = pd.DataFrame(
    {
        "symbol": ["GOTO.JK", "BBCA.JK"],
        "shareholders": [
            [{"name": "Masyarakat Non Warkat", "type": "Masyarakat Non Warkat",
              "share_amount_new": "0.0", "share_percentage_new": "0.0"}],
            [{"name": "Public", "type": "More Than 5%",
              "share_amount_new": "51859707978", "share_percentage_new": "42.068%"}],
        ],
        "directors": [[{"name": "X", "position": "Director"}]] * 2,
        "commissioners": [[{"name": "Y", "position": "Commissioner"}]] * 2,
    }
)
class _MapsClient:
    def table(self, name):
        class Q:
            def select(self, *a, **k):
                return self

            def eq(self, *a, **k):
                return self

            def execute(self):
                return types.SimpleNamespace(
                    data=[{"symbol": "BBCA.JK", "company_name": "Bank Central Asia Tbk"}]
                )

        return Q()


cleaned = cleaner.process_ownership_col(mixed, "shareholders", _MapsClient())
assert "BBCA.JK" in set(cleaned["symbol"]), "valid symbol survives the zero-row neighbour"
assert "GOTO.JK" not in set(cleaned["symbol"]), "zero-row symbol yields no cleaned rows"

# IDX's 'Masyarakat Lainnya' retail label folds to Public so free float still resolves
lain = pd.DataFrame({
    "symbol": ["X.JK"],
    "shareholders": [[{"name": "Masyarakat Lainnya", "type": "More Than 5%",
                      "share_amount_new": "81700000", "share_percentage_new": "13.44%"}]],
    "directors": [[{"name": "D", "position": "Director"}]],
    "commissioners": [[{"name": "C", "position": "Commissioner"}]],
})
cl = cleaner.process_ownership_col(lain, "shareholders", _MapsClient())
assert [r["name"] for r in cl.iloc[0]["shareholders"]] == ["Public"]

# all retail labels fold into ONE Public row even when IDX `Kategori` (type) differs
dup = pd.DataFrame({
    "symbol": ["D.JK"],
    "shareholders": [[
        {"name": "Masyarakat", "type": "Kurang dari 5%",
         "share_amount_new": "100", "share_percentage_new": "10%"},
        {"name": "Masyarakat Lainnya", "type": "Lebih dari 5%",
         "share_amount_new": "50", "share_percentage_new": "5%"},
        {"name": "Masyarakat Non Warkat", "type": "Masyarakat Non Warkat",
         "share_amount_new": "25", "share_percentage_new": "2%"},
    ]],
    "directors": [[{"name": "D", "position": "Director"}]],
    "commissioners": [[{"name": "C", "position": "Commissioner"}]],
})
out = cleaner.process_ownership_col(dup, "shareholders", _MapsClient()).iloc[0]["shareholders"]
assert len(out) == 1 and out[0]["name"] == "Public", out
assert abs(out[0]["share_amount"] - 175) < 1e-6 and abs(out[0]["share_percentage"] - 0.17) < 1e-9, out


# --- stubbed supabase client ----------------------------------------------------
class _Resp:
    def __init__(self, data=None):
        self.data = data if data is not None else []


class _Query:
    def __init__(self, store, table):
        self.store, self.table = store, table

    def select(self, *a, **k):
        return self

    def lte(self, *a, **k):
        return self

    def eq(self, *a, **k):
        return self

    def update(self, payload):
        self.store.updated.append((self.table, payload))
        return self

    def upsert(self, records, **k):
        self.store.upserted = records
        return self

    def execute(self):
        if self.table == "idx_ipo_details":
            return _Resp([{"symbol": "GOTO.JK"}])
        if self.table == "idx_company_profile":
            return _Resp(self.store.profiles)
        return _Resp([])


class _Store:
    def __init__(self, profiles):
        self.profiles, self.upserted, self.updated = profiles, None, []

    def table(self, name):
        return _Query(self, name)


stored_goto = [{"name": "Public", "type": "More Than 5%", "share_amount": 575846635491,
                "share_percentage": 0.4834}]
stored_anda = [{"name": "Public", "type": "More Than 5%", "share_amount": 10,
                "share_percentage": 0.1}]
profiles = []
for sym, sh in (("GOTO.JK", stored_goto), ("ANDA.JK", stored_anda)):
    row = {c: None for c in mn.all_columns}
    row.update(symbol=sym, company_name=f"{sym} Tbk", delisting_date=None, alias=[],
               nologo=True, shareholders=sh, directors=[], commissioners=[],
               audit_committees=[], subsidiaries=[])
    profiles.append(row)

store = _Store(profiles)
updater = mn.IdxProfileUpdater(supabase_client=store)
active = {p["symbol"]: p["company_name"] for p in profiles}
active.update({f"FAKE{i}.JK": f"Fake {i}" for i in range(800)})
updater._retrieve_active_symbols = lambda: active
updater._retrieve_idx_profile = lambda symbol: {
    "symbol": symbol,
    "shareholders": [
        {"name": "Masyarakat Non Warkat", "type": "Masyarakat Non Warkat",
         "share_amount_new": "0.0", "share_percentage_new": "0.0"}
        if symbol == "GOTO.JK"
        else {"name": "Masyarakat Non Warkat", "type": "Masyarakat Non Warkat",
              "share_amount_new": "10", "share_percentage_new": "0.0"}
    ],
    "directors": [], "commissioners": [], "audit_committees": [],
    "subsidiaries": [], "delisting_date": None,
}
updater.update_company_profile_data(update_new_symbols_only=False,
                                    target_symbols=["GOTO.JK", "ANDA.JK"])
rows = updater.updated_rows.set_index("symbol")

def _norm(rows):
    # process_ownership_col emits "symbol": null for unmatched holders; upsert strips it
    return [{k: v for k, v in r.items() if v is not None} for r in rows]


assert _norm(rows.at["GOTO.JK", "shareholders"]) == stored_goto, "zero payload kept stored rows"
assert _norm(rows.at["ANDA.JK", "shareholders"]) == stored_anda, "filtered-out symbol kept stored rows"

# 4. upsert payload: a None shareholders must not inherit the previous row's list
updater.new_data = pd.DataFrame(
    [dict(p, shareholders=stored_goto) for p in profiles]
    + [dict(profiles[0], symbol="NEW.JK", company_name="New Tbk", shareholders=None)]
)
updater.modified_symbols = {"GOTO.JK", "ANDA.JK", "NEW.JK"}
updater.updated_rows = updater.new_data.query("symbol in @updater.modified_symbols")
updater.upsert_to_db(save_current_data=False)
by_sym = {r["symbol"]: r for r in store.upserted}
assert by_sym["GOTO.JK"]["shareholders"] == stored_goto
assert by_sym["NEW.JK"]["shareholders"] is None, "None must not leak previous row's list"

# 5. cleaning failure keeps stored shareholders instead of raw payload
store2 = _Store([dict(p) for p in profiles])
updater2 = mn.IdxProfileUpdater(supabase_client=store2)
updater2._retrieve_active_symbols = lambda: active
updater2._retrieve_idx_profile = lambda symbol: {
    "symbol": symbol,
    "shareholders": [{"name": "Masyarakat Non Warkat", "type": "Masyarakat Non Warkat",
                      "share_amount_new": "76", "share_percentage_new": "99"}],
    "directors": [], "commissioners": [], "audit_committees": [],
    "subsidiaries": [], "delisting_date": None,
}


def _boom(*a, **k):
    raise RuntimeError("boom")


updater2.ownershipcleaner.process_ownership_col = _boom
updater2.update_company_profile_data(update_new_symbols_only=False,
                                    target_symbols=["GOTO.JK"])
got = updater2.updated_rows.set_index("symbol").at["GOTO.JK", "shareholders"]
assert _norm(got) == stored_goto, f"failure path leaked raw payload: {got}"
if _os.path.exists("ownership_data_uncleaned.csv"):
    _os.remove("ownership_data_uncleaned.csv")

# 6. brand-new symbol, no stored row, unusable payload -> None (no raw payload, no crash)
store3 = _Store([dict(profiles[0])])
updater3 = mn.IdxProfileUpdater(supabase_client=store3)
updater3._retrieve_idx_profile = lambda symbol: {
    "symbol": symbol, "shareholders": [GOTO_ROW],
    "directors": [], "commissioners": [], "audit_committees": [],
    "subsidiaries": [], "delisting_date": None,
}
updater3._retrieve_new_ipo_symbols = lambda *a, **k: ["NEW.JK"]
updater3._retrieve_active_symbols = lambda: active
updater3.update_company_profile_data(update_new_symbols_only=True,
                                    target_symbols=["NEW.JK"])
new_sh = updater3.updated_rows.set_index("symbol").at["NEW.JK", "shareholders"]
assert new_sh is None or pd.isna(new_sh), f"cold start kept payload: {new_sh}"
assert updater3._idx_shareholders_missing == ["NEW.JK"], "missing-IDX counter feeds the drift warning"
if _os.path.exists("ownership_data_uncleaned.csv"):
    _os.remove("ownership_data_uncleaned.csv")

print("OK: all shareholder guard checks passed")
