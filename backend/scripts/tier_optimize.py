"""
The tier optimizer: re-measures the floors and the near-tier "from" bands.

THE BETTOR, 4 Oct, on the near groups that held up on their own (all
seven rates 0-3% under the bar but under 1.17: 93.3% on 15; 5%+ under the
bar but under 1.20: 84.5% and 83.4% on 168 and 163): "make those the real
strong from and strong watch from cards, with an optimizer inside the
workflow, that whenever those drop under 81%, or if another becomes
better ... Medium has not enough to prove now, so leave those as is, but
whenever a better analysis happens let it change them. Make sure
everything stays in sync."

Run every two days by bank-refresh, before the render, so the board, the
search words, the band tables and Learn all read the same file.

THE POPULATION is the one every band table uses: this session's settled,
counted cards (not red, not declined), each at its FIRST-SIGHT best price
against its stamped play bar (config/forward_log.tsv).

THE FLOORS. Each tier's floor is its break-even, 1 / hit, over the cards
its rules select BEFORE any floor is applied — so the floor never decides
its own sample:
    STRONG        all seven rates at 80%+, no more than 5% under the bar
    MEDIUM        fewer than seven, at or over the bar
    STRONG WATCH  5% or more under the bar
A floor moves only on FLOOR_MIN_N settled cards or more (MEDIUM, at 40,
is held) and only when the new break-even is FLOOR_STEP or more away
from the old one, so it does not twitch a cent with every result.

THE MEDIUM BANDS (4 Oct). Each gap band of the MEDIUM tier gets a state:
good (80%+ and a gain on 5+: a mark on the pill), skip (a loss under 70%:
advised SKIP, still counted), none, and hard: every band is DECLINED from
the day it reaches 50 settled cards, whatever it has done, and stays so
(the bettor, 4 Oct: "weak needs to move to declined whenever one of its
bands gets 50 cards"). Measured with the hard rule off, so the count keeps
running.

THE FROM BANDS. Under the (new) floors, the near groups are the cards
that met a tier's rules but not its price; each gap band of each group
is ON while it lands FROM_HIT or more on FROM_MIN_N or more, and OFF
otherwise. A band that later earns it comes on by itself.

Writes config/tier_params.tsv (what the board reads) and appends every
change to config/tier_params_log.tsv. Moves nothing in the engine.
"""
from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import board, forward_settle as fs, webapp as w  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
PARAMS = ROOT / "config" / "tier_params.tsv"
LOG = ROOT / "config" / "tier_params_log.tsv"

FLOOR_MIN_N = 100
FLOOR_STEP = 0.02
# A FLOOR THE BETTOR HAS FIXED BY HAND. When STRONG gave up the 3-5%
# under band (11 Oct) the tier's break-even fell to 1.11, and a 1.11
# floor would have swept the all-seven 0-3% under cards under the old
# floor into STRONG — the very cards he had just chosen to keep OUT of
# the play pill and show as ★ STRONG FROM instead. So the strong floor
# is held at the price he decided on; drop the entry to let the
# optimizer measure it again.
FLOOR_HELD = {"strong": 1.17}
FROM_HIT = 81.0
FROM_MIN_N = 15
# MEDIUM by gap band (the bettor, 4 Oct): a mark where it has paid, SKIP
# advice where it has lost, a hard decline once the loss holds on HARD_N.
MED_GOOD_HIT, MED_GOOD_N = 80.0, 5
# WEAK BAND TO DECLINED AT 50 (the bettor, 4 Oct: "weak needs to move to
# declined whenever one of its bands gets 50 cards; one band can go earlier
# than the other"). A band reaching MED_HARD_N settled cards is declined from
# that day, whatever it has done, and stays declined.
MED_BAD_HIT, MED_HARD_N = 70.0, 50
# THE MOVER'S BARS (the bettor, 14 Oct: "85%+ positive ROI on 30+
# promotes ... when now playable or watch profiles in their bandsample
# start dropping below a good hitrate ... they can move to declined").
# 80% is the board's own word for a good rate — the WEAK band mark's —
# and a play cell is held unless the ROI agrees with the hit rate,
# because a feed ROI is optimistic for him anyway.
MOVE_MIN_N = w.MOVE_MIN_N           # 30
MOVE_UP_HIT = w.MOVE_UP_HIT         # 85.0
MOVE_DOWN_HIT = w.MOVE_DOWN_HIT     # 80.0


def cards() -> list[dict]:
    fx = board.load()
    byday = {(f.kickoff.split(" ")[0], f.teams): f for f in fx}
    final = {}
    for f in fx:
        if f.settled and "—" in f.status:
            sc = f.status.split("—")[-1].strip().split(" ")[0]
            if "-" in sc:
                try:
                    h, a = sc.split("-")
                    final[(f.kickoff.split(" ")[0], f.teams)] = (int(h), int(a))
                except ValueError:
                    pass
    first: dict = {}
    for ln in w.FORWARD.read_text().splitlines():
        if ln.startswith("#") or not ln.strip():
            continue
        p = ln.split("\t")
        if len(p) < 13 or p[1] < w.SESSION_DATE or fs._artefact(p[5]):
            continue
        first.setdefault((p[1], p[3]), p)
    out = []
    for key, p in first.items():
        if key not in final or key not in byday:
            continue
        f = byday[key]
        # THE CELLS INSIDE DECLINE ARE ALREADY IN HERE (14 Oct). main()
        # measures with the WEAK band rule and the mover both OFF, so a
        # card either of them declined is not declined here and counts —
        # which is what lets a no-play cell earn its way back. The other
        # declines stay out, and must: a red card is the tier saying avoid
        # (releasing a red profile is profile_review.py's job), and a card
        # declined by the O1.5 band, a strike combo or an unsafe tag would
        # not be freed by promoting its cell, so measuring it here would
        # only drag the cell's record down with cards the promotion could
        # never reach. O1.5 alone holds 30 of the 41 cards in WEAK's
        # 3-6% over cell.
        if p[7].endswith("red") or w.is_declined(f):
            continue
        try:
            need, best = float(p[9]), float(p[11] or p[10])
        except ValueError:
            continue
        got = fs._settle(p[5], *final[key])
        if got is None or need <= 0:
            continue
        try:
            claim = float(p[6])
        except ValueError:
            claim = 0.0
        gap = (best / need - 1) * 100
        seven = w.all_seven(f, p[7])
        out.append(dict(key=key, best=best, gap=gap, band=w.gap_band(gap),
                        seven=seven, hit=bool(got[1]),
                        prof=w.profile_name(p[5], p[7], claim, gap, best, seven),
                        pl=got[0] * (best - 1) if got[0] > 0 else got[0]))
    return out


def rate(xs: list[dict]) -> tuple[int, float | None]:
    return len(xs), (sum(x["hit"] for x in xs) / len(xs) * 100 if xs else None)


def main() -> None:
    # Measure with the MEDIUM hard rule off: a band it declines must stay
    # in the sample, or it could never show that it has recovered.
    w._MEDBAND_OFF = True
    # AND WITH THE MOVER OFF (14 Oct): a cell the mover declined would
    # otherwise leave the record and could never show that it recovered.
    w._MOVES_OFF = True
    cs = cards()
    under = w.STRONG_UNDER
    pops = {
        # the bands STRONG gave up are not STRONG, so they do not set its
        # floor either (3-5% under, 11 Oct; 10%+ over, 14 Oct)
        "strong": [c for c in cs if c["seven"] and c["gap"] >= -under
                   and c["band"] not in w.STRONG_WEAK_BANDS],
        "medium": [c for c in cs if not c["seven"] and c["gap"] >= 0],
        "strong watch": [c for c in cs if c["gap"] <= -w.STRONG_WATCH_UNDER],
    }
    today = dt.date.today().isoformat()
    old_floor = dict(w.TIER_MIN)
    old_bands = {g: set(b) for g, b in w.FROM_BANDS.items()}
    floors, rows, changes = {}, [], []
    for t, pop in pops.items():
        n, hit = rate(pop)
        be = 100 / hit if hit else None
        cur = old_floor[t]
        if t in FLOOR_HELD:
            new = FLOOR_HELD[t]
            note = (f"held by hand (the bettor, 11 Oct); measured "
                    f"{be:.3f} on {n}" if be else "held by hand")
            if new != cur:
                changes.append(f"floor {t}: {cur:.2f} -> {new:.2f} (held by hand)")
        elif be is None:
            note = "no settled cards"
            new = cur
        elif n < FLOOR_MIN_N:
            note = f"held: {n} settled, needs {FLOOR_MIN_N}"
            new = cur
        elif abs(be - cur) < FLOOR_STEP:
            note = f"held: break-even {be:.3f} within {FLOOR_STEP} of {cur:.2f}"
            new = cur
        else:
            new = round(be, 2)
            note = f"moved from {cur:.2f}"
            changes.append(f"floor {t}: {cur:.2f} -> {new:.2f} ({hit:.1f}% on {n})")
        floors[t] = new
        rows.append(["floor", t, f"{new:.2f}", str(n),
                     f"{hit:.1f}" if hit is not None else "",
                     f"{be:.3f}" if be else "", note])
    near = {
        "strong": [c for c in pops["strong"] if c["best"] < floors["strong"]],
        "strong watch": [c for c in pops["strong watch"]
                         if c["best"] < floors["strong watch"]],
    }
    for g, pop in near.items():
        for _lo, _hi, band in w.GAP_BANDS:
            xs = [c for c in pop if c["band"] == band]
            if not xs:
                continue
            n, hit = rate(xs)
            on = n >= FROM_MIN_N and hit >= FROM_HIT
            was = band in old_bands.get(g, set())
            if on != was:
                changes.append(f"from {g} {band}: {'on' if on else 'off'} "
                               f"({hit:.1f}% on {n})")
            rows.append(["from", g, band, "on" if on else "off", str(n),
                         f"{hit:.1f}", f"near {g}: rules met, under the "
                         f"{floors[g]:.2f} floor"])
    meds = [c for c in pops["medium"] if c["best"] >= floors["medium"]]
    for _lo, _hi, band in w.GAP_BANDS:
        xs = [c for c in meds if c["band"] == band]
        if not xs:
            continue
        n, hit = rate(xs)
        roi = sum(c["pl"] for c in xs) / n * 100
        prev = w.MED_BANDS.get(band)
        was = prev[0] if prev else "none"
        if n >= MED_HARD_N or was == "hard":
            state = "hard"
        elif n >= MED_GOOD_N and hit >= MED_GOOD_HIT and roi > 0:
            state = "good"
        elif roi < 0 and hit < MED_BAD_HIT:
            state = "skip"
        else:
            state = "none"
        since = (prev[4] if prev and was == "hard" and prev[4] else today) \
            if state == "hard" else ""
        if state != was:
            changes.append(f"medium {band}: {was} -> {state} "
                           f"({hit:.1f}% on {n}, {roi:+.1f}%)")
        rows.append(["medband", band, state, str(n), f"{hit:.1f}",
                     f"{roi:+.1f}", since])
    # THE BAND MOVER, BOTH WAYS (the bettor, 14 Oct). Every profile by gap
    # band, the play boards and everything inside decline alike:
    #   a no-play cell promotes at MOVE_UP_HIT with a gain on MOVE_MIN_N+
    #   a play cell declines under MOVE_DOWN_HIT with a ROI at or under 0
    #   a watch/live cell declines under MOVE_DOWN_HIT, ROI ignored — it is
    #   bought live at a price the feed never printed, so its feed ROI
    #   says nothing ("ignore ROI in WATCH/LIVE profiles")
    # On the same population as every other row here (see cards): the
    # WEAK band rule and the mover are off, so the cells inside decline
    # are measured on the cards a promotion would actually free.
    for prof in w.PROFILES:
        kind = w.profile_kind(prof)
        for _lo, _hi, band in w.GAP_BANDS:
            xs = [c for c in cs if c["prof"] == prof and c["band"] == band]
            if not xs:
                continue
            n, hit = rate(xs)
            roi = sum(c["pl"] for c in xs) / n * 100
            prev = w.MOVE_STATS.get((prof, band))
            was = prev[0] if prev else "none"
            if (prof, band) in w.STRONG_FAST_CELLS:
                # their own bar (23 Nov): 25 cards at 80%+, ROI not asked
                mv = ("promote" if n >= w.STRONG_FAST_N
                      and hit >= w.STRONG_FAST_HIT else "none")
            elif n < MOVE_MIN_N:
                mv = "none"
            elif kind == "no play":
                mv = "promote" if hit >= MOVE_UP_HIT and roi > 0 else "none"
            elif kind == "play":
                mv = "decline" if hit < MOVE_DOWN_HIT and roi <= 0 else "none"
            else:
                mv = "decline" if hit < MOVE_DOWN_HIT else "none"
            since = (prev[4] if prev and was == mv and prev[4] else today) \
                if mv != "none" else ""
            if mv != was:
                changes.append(f"move {prof} {band}: {was} -> {mv} "
                               f"({hit:.1f}% on {n}, {roi:+.1f}%)")
            rows.append(["move", prof, band, mv, str(n), f"{hit:.1f}",
                         f"{roi:+.1f}", since])
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M")
    head = ("# Tier floors and near-tier FROM bands, set by scripts/tier_optimize.py\n"
            f"# (two-day bank refresh). Last run {stamp} UTC on {len(cs)} settled\n"
            "# counted cards at first-sight prices. Floors move on "
            f"{FLOOR_MIN_N}+ cards and a {FLOOR_STEP:.2f}+ step;\n"
            f"# a FROM band is on at {FROM_HIT:.0f}%+ on {FROM_MIN_N}+ cards. "
            "Read by webapp at import.\n"
            "# MEDIUM bands: good at 80%+ with a gain on 5+; skip on a loss under 70%;\n"
            f"# hard (declined from the date in the last column) on {MED_HARD_N}+.\n"
            f"# move rows: every profile by gap band on {MOVE_MIN_N}+ settled cards —\n"
            f"# a no-play cell PROMOTES at {MOVE_UP_HIT:.0f}%+ with a gain (measured on\n"
            "# every card it has, declines included); a play cell DECLINES under\n"
            f"# {MOVE_DOWN_HIT:.0f}% with a ROI at or under zero, a watch/live cell under\n"
            f"# {MOVE_DOWN_HIT:.0f}% whatever its ROI. Recomputed every run: a cell reverts\n"
            "# by itself. Measured with the mover and the WEAK hard rule off.\n"
            "# move\tprofile\tband\tpromote|decline|none\tn\thit\troi\tsince\n"
            "# kind\ttier\tvalue/band\tn|state\thit|n\tbreak-even|hit\tnote\n"
            "# medband\tband\tstate\tn\thit\troi\thard since\n")
    PARAMS.write_text(head + "".join("\t".join(r) + "\n" for r in rows))
    w.seven_lock_write()
    if changes:
        new_log = not LOG.exists()
        with LOG.open("a") as fh:
            if new_log:
                fh.write("# Every change tier_optimize.py made: when, what, on what.\n")
            for c in changes:
                fh.write(f"{stamp}\t{c}\n")
    for r in rows:
        print("\t".join(r))
    print("changes:", "; ".join(changes) if changes else "none")


if __name__ == "__main__":
    main()
