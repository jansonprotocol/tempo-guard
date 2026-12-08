"""Season keys follow the date (8 Dec: the list ended at 2026, and every
2027 result of a calendar-year league would have been filed under it)."""
import datetime as dt

from app.data import sources


def test_a_match_is_filed_under_the_season_it_belongs_to():
    bra, eng = sources.get("BRA-SA"), sources.get("ENG-PL")
    assert bra.season_of(dt.date(2027, 2, 1)) == "2027"
    assert bra.season_of(dt.date(2026, 12, 6)) == "2026"
    assert eng.season_of(dt.date(2027, 2, 1)) == "2026-27"
    assert eng.season_of(dt.date(2027, 7, 1)) == "2027-28"
    assert eng.season_of(dt.date(2027, 6, 30)) == "2026-27"


def test_the_current_season_rolls_over_by_itself(monkeypatch):
    class Jan2027(dt.date):
        @classmethod
        def today(cls):
            return cls(2027, 1, 15)
    monkeypatch.setattr(sources, "date", Jan2027)
    assert sources.get("BRA-SA").default_seasons()[-1] == "2027"
    assert sources.get("ENG-PL").default_seasons()[-1] == "2026-27"
    assert sources.get("BRA-SA").all_seasons()[-1] == "2027"


def test_no_season_file_carries_the_wrong_kind_of_label():
    import glob, os
    for code, s in sources.LEAGUES.items():
        for p in glob.glob(f"{os.path.dirname(__file__)}/../../data/{code}/*.parquet"):
            k = os.path.basename(p)[:-8]
            assert ("-" in k) != s.calendar_year, (code, k)
