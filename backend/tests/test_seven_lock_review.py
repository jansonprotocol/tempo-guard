"""Two fixes of 3 Dec, both bringing the code back to rules he had set.

1. The two-day profile review neither measures nor moves a watch or live
   card (14 Oct: "ignore ROI in WATCH/LIVE profiles").
2. A card's "all seven rates" answer is locked at its first reading
   (4 Oct: "everything must get locked as soon as a card comes in").
"""
from types import SimpleNamespace as NS

from scripts import webapp as w


def card(kick="2026-12-05 20:00", teams="Home v Away"):
    return NS(kickoff=kick, teams=teams, settled=True, status="")


def test_a_watch_or_live_card_is_exempt_from_the_review(monkeypatch):
    for prof in ("LIVE INPLAY GOOD", "STRONG WATCH", "STRONG WATCH FROM",
                 "★ STRONG FROM"):
        monkeypatch.setattr(w, "card_profile", lambda f, p=prof: (p, "10%+ under"))
        assert w.review_exempt(card()), prof
        assert w.review_move(card()) is None, prof


def test_a_play_or_no_play_card_is_still_reviewed(monkeypatch):
    for prof in ("★ STRONG", "MILD", "WEAK",
                 w.U_ + "5%+ under, band off"):
        monkeypatch.setattr(w, "card_profile", lambda f, p=prof: (p, "10%+ under"))
        assert not w.review_exempt(card()), prof


def test_the_first_seven_answer_is_kept(monkeypatch, tmp_path):
    lock = tmp_path / "seven_lock.tsv"
    monkeypatch.setattr(w, "SEVEN_LOCK", lock)
    monkeypatch.setattr(w, "_SEVEN_LOCK", None)
    answers = iter([True, False])
    monkeypatch.setattr(w, "_all_seven", lambda f, lab: next(answers))
    f = card()
    assert w.all_seven(f, "green") is True
    w._SEVEN_DONE.clear()                  # a later render, same process
    assert w.all_seven(f, "green") is True  # not re-read: the bank moved, the card did not


def test_the_lock_file_is_read_first_answer_wins(monkeypatch, tmp_path):
    lock = tmp_path / "seven_lock.tsv"
    lock.write_text("# head\n2026-12-05\tHome v Away\tgreen\t1\n"
                    "2026-12-05\tHome v Away\tgreen\t0\n")
    monkeypatch.setattr(w, "SEVEN_LOCK", lock)
    monkeypatch.setattr(w, "_SEVEN_LOCK", None)
    monkeypatch.setattr(w, "_all_seven", lambda f, lab: False)
    assert w.all_seven(card(), "green") is True
