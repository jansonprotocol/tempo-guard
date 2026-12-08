# Working agreements — ATHENA: Tempo Guard

Standing instructions from the bettor, in his own words where possible.
This file exists because a session ends and an instruction given in chat
dies with it. Add to it when he states a rule; do not invent entries.

## How to report to him

**WRONG LANE IS AN ALERT, NOT A PARAGRAPH.** (24 Sep, after the Georgia v
Northern Ireland warning was buried mid-answer and he only found it after
the bet lost: "that was a bit drowning in the text. Whenever you see me
taking a wrong lane, put that immediately on top and again on the bottom,
also maybe bold with an alert symbol to make it catch my attention.")

WHEN IT APPLIES: in chat, when he sends a bet slip to be logged or
checked. It is not a repo-wide alarm and not something to raise
unprompted.

WHAT A WRONG LANE IS, and it is only this: **the bet is on the OPPOSITE
SIDE to the card.** He buys an over where the card prices an under, or
the reverse. Georgia v Northern Ireland, 25 Sep, is the case that made
the rule — the card was Under 4.25 and he bought Over 1.5. (He narrowed
it himself, 25 Sep: "it's really about taking a completely wrong lane,
the opposite like Ireland with over instead of under.")

WHAT IT IS NOT. None of these earns the alert; they belong in the body
of the reply like any other observation:

- a card whose edge is under the +1% playable bar — priced but not
  selected;
- a different LINE on the same side (U4.5 against the card's U4.25);
- a price that sits under the buy-from bar.

When a wrong lane is present, the reply OPENS with it and CLOSES with
it, bold, with an alert symbol, same fixture and same sentence both
times. Everything else goes between. When the slip is clean, say so in
one line up front so the silence reads as a check rather than an
omission.

**THE SECOND ALERT IS RETIRED — THE BAND CHECK IS DUMPED.** (1 Nov,
after it was scored: "Dump this tracking. The new by league tracking
looks more promissing.") From 4 Oct a leg whose gap band "did not
agree" got the top-and-bottom alert treatment. It was tracked for a
month precisely so this could be asked, and the answer was no.

`scripts/flag_worth.py` scored every word against what the card's own
TIER already predicted — stratified, leave-one-out, because the words
are not spread evenly across tiers and a veto lands far more often on a
weak card than on a STRONG one. On the 681 rows read live and frozen at
kickoff: **vetoes 69.2% against a tier that predicted 72.3%, z −0.36**;
across all 1,312 rows including the backfilled ones, **+0.96 — slightly
BETTER than its tier**. The veto was describing which cards it fired
on, not how they finished. `close` was the only word with signal
(z −2.83) and it was the one that never got an alert.

SO IT IS GONE, not demoted: the verdict word off the card, the "Does
the band back the tier?" table off the Found bets tab, `band_call` and
`_call_of` out of webapp, config/tier_band_log.tsv deleted and dropped
from every job's commit list. Recoverable from git history if the
question is ever reopened.

AND THE RECORD LINES WENT AFTER IT (4 Nov: "I also still see: my bets
and all cards from band hitrates tracking. It can go"). "this band,
priced … / my bets … / all cards …" is off the card too, with
`band_read` and BAND_STATS. The VS BAR line stays — it is the card's own
gap band, which every profile and the buy bar are built on — and the
Found bets tab's band tables and config/band_log.tsv are untouched.

SO THERE IS NO SECOND ALERT ON A SLIP ANY MORE. The wrong-lane alert
above is the only one. The league cross-check below is a flag on the
card and is NOT an alert — it has not earned one, and the band check is
the reason that bar now exists: a flag gets the alert treatment when
flag_worth says it predicts, not before.

**THE THIRD CHECK: DOES THE LEAGUE BACK THE PROFILE?** (31 Oct, reading
the league x profile grid: "Look at Mexico for example at sw from. 79%.
Strong watch has a higher expectancy. A big veto > decline there would
help then ... put a little confirmation or veto under the give final
athena lane: something in the idea of 'cross checked: OK' or 'cross
checked: veto'. Also put a little current nummer it reflects on next
it ... Let athena also keep track of those numbers so they stay up to
date.") Under the card's FINAL lane, below the buy bar:

    ✓ cross-checked: OK   · ENG-PL in STRONG 89% on 9 · profile 86%
    ⚠️ cross-checked: VETO · MEX-LMX in STRONG WATCH FROM 79% on 34 · profile 86%

How THIS competition has done inside THIS profile on the settled
counted cards. A league with no cards in the profile yet still gets
the line and says so — "BRA-SA in MILD 0 games yet" (4 Nov: "If it's 0
games, state that") — and it stays on the card after kickoff and on
Completed, read from the log as it was frozen at kickoff. Not band-specific — the profile whole, which is what he
asked for. `webapp.league_call`, filled once per render by
`build_league` the way MARKET_BAR and BAND_STATS are, so the numbers
move with the record.

IT IS COMPARED WITH THE PROFILE, NOT THE BOARD, and that is the whole
arithmetic. Leagues sit unevenly across profiles — MLS is thick in the
watch families, BRA-SB in the play ones — so a league's raw rate mostly
reports which profiles it lands in. The baseline is the profile's own
rate with THAT LEAGUE TAKEN OUT, so a league never sets the bar it is
judged against.

THE WORDS: **veto** at `LEAGUE_VETO` (5) points or more under the
profile, **OK** within `LEAGUE_OK` (2) of it or better, **close** in
between, **thin** under `LEAGUE_MIN_N` (10) cards, which says nothing
else. The thresholds come from what the record can resolve: a ten-point
gap separates on about thirty cards, a five-point gap needs three
hundred.

A FLAG, NOT A DECLINE — his words, "numbers are somewhere to tin to
immediately start declining. But good data to have to start." It moves
no card, no tier, no record and no tab. config/league_cell_log.tsv
keeps one row per pending card, frozen at kickoff, so the flag's own
worth can be measured later — `scripts/flag_worth.py` scores it, the
same way it scored and retired the band check on 1 Nov.

WHAT IT READ ON THE FIRST RUN: 204 cards carried a line — 117 thin, 44
OK, 24 close, 19 veto. His own example came out as he called it,
MEX-LMX in STRONG WATCH FROM at 79% on 34 against a profile of 86%.
The other two he named read differently against the profile baseline
than against Mexico: ENG-CH 83% on 23 and FRA-L2 82% on 40 are both
`close`, slightly UNDER the 86% profile rather than above it — they
look strong next to Mexico, not next to their own profile. TUR-SL at
88% on 17 is OK.

**WEAK MEANS NO PLAY.** (4 Oct: "Medium actually looks weak to me ... label
it weak"; then "everything else is also weak, all below 75% ... leaving it
now for data, but weak basically means no plays.") The tier once called
MEDIUM is shown as WEAK, and so is any untiered play under its tier's
floor; both land about 72-75% on counted cards. On the board they read
"WEAK · NO PLAY" but stay in the record for data. **Each WEAK gap band
moves to DECLINED the day it reaches 50 settled cards**, one band at a time
(4 Oct: "weak needs to move to declined whenever one of its bands gets 50
cards; one band can go earlier than the other") — set by
scripts/tier_optimize.py, shown as "n/50" on the pill. A card already a
play or carrying a bet keeps its place (a play stays a play). When a slip leg is on a WEAK card, say so in the body; it
is not an alert.

**STRONG STOPS AT 3% UNDER THE BAR.** (11 Oct: "Move this 3-5 under
strong to weak and replace with Unlabeled all 7 rates 0-3 under".) Split
by band, STRONG's old 0-5% under half was two different cards: 0-3%
under landed 30 of 33 (+11.2%), 3-5% under 11 of 16 (-16.8%,
break-even 1.45). So `STRONG_UNDER` is 3, and an all-seven card in the
3-5% under band at a price STRONG would once have taken is **WEAK**,
never a play, still counted. Its place goes to the all-seven 0-3% under
cards under the floor (21 cards, 100%, +14.0%): they are **★ STRONG
FROM**, a named profile and a buy-from price, NOT the play pill — his
call, 11 Oct, when asked whether to waive the floor for them instead.
THE 1.17 STRONG FLOOR IS HELD BY HAND for that reason
(`tier_optimize.FLOOR_HELD`): with the 3-5% band gone the tier's
break-even falls to about 1.11, and a 1.11 floor would sweep those very
cards into STRONG. Drop the entry to let the optimizer measure it again.

**LIVE INPLAY GOOD: THE HALF OF STRONG WATCH HE CAN ACTUALLY BUY.**
(14 Oct, after he described the entry: "with overs that means waiting up
to about 20-25 minutes with 0-0 ... with unders I actually need goals ...
those never reached my sample".) A STRONG WATCH card is bought in play,
and the wait itself selects the match. Simulated against config/live_log.tsv
over the 560 settled STRONG WATCH and FROM cards, the 85.5% headline is
not his: OVERS he can only buy while it is goalless, and the matches
where a goal came first — which he never buys — land 96.3%, leaving him
38 of 48 (79.2%, break-even 1.26); UNDERS he can only buy once goals go
in, and those are the matches that overrun (by 30' the games finishing 5+
average 1.15 goals against 0.52, 32% already 2+ against 7%), so buying an
under BECAUSE goals went in selects the blow-ups. NOTHING on the card
separates them — colour, claim and band differ by under two points.
So the pill reads **LIVE INPLAY GOOD · from X** on an over (from 1.30) or
a green under claiming 85%+ (29 of 32, 90.6%, from 1.15); every other
STRONG WATCH card keeps its own label and board, and ONLY these reach the
Running tab. webapp.live_good; tracked as its own row on the Profiles page.

**WEAK IS A DECLINE.** (14 Oct: "Make weak = declined. Never going to
play those. Only 3-6% over 11, 90.9%, +23.7% from the profile board shows
potential, but too thin to conclude now. The workflow might promote it
later.") WEAK had been no-play-but-counted since 4 Oct, each band
declining itself at 50 cards; it lands 75.2% overall. Now the whole tier
is declined at once and leaves the record, EXCEPT `WEAK_KEPT_BAND`
(3-6% over), which keeps its place and keeps counting so the optimizer
can promote it if the record holds. Both routes into WEAK are covered —
the MEDIUM tier and an all-seven card in a band STRONG gave up —
because `medband_state` now answers for both.

AND NOT ON ANY BOARD AT ALL, THE KEPT BAND INCLUDED (14 Oct, first on
the three MLS cards reading "WEAK - NO PLAY" on Playable — "I want all
weak from the playable board. We still track it record ofcourse" — and
then, when they turned up one tab along: "weak is still on the board, but
now at Live Watch. Its also on profiles board"). THE KEPT BAND IS GONE:
3-6% over was held out of the decline so its record would keep running,
and it no longer needs to be, because the band mover measures with
`_MEDBAND_OFF` on — a declined cell keeps counting and promotes itself at
MOVE_MIN_N and MOVE_UP_HIT with a gain. BOTH ROUTES ARE DECLINED: the
MEDIUM tier and an all-seven card in a band STRONG gave up
(`medband_declined`), and the untiered play — at or over its bar but
under its tier's floor, which wears no tier and which `medband_state`
never answered for (`weak_declined`, the last three on Live Watch; about
72% on 10 settled cards, which left the record with them). The pill on a
declined WEAK card reads "declined - WEAK"; 37 cards wear it.
TWO STRAGGLERS, pre-existing: the Profiles page's WEAK row still holds
Luzern v Vaduz and Young Boys v Luzern (2 and 5 Sep, 10%+ over). The
decline reads the FROZEN call (the last forward-log row) and the Profiles
page reads the FIRST-SIGHT row; on those two the starred lane moved
between the two rows, so one reading says WEAK and the other says no
play. Making them agree means changing which row the decline reads, which
moves the record for every card — not worth it for two.
`webapp.weak_noplay` is the test the pill makes - a play that is not
STRONG - and it keeps WEAK off Playable and Watch; the decline above now
keeps it off Live Watch and Running too, so every WEAK card reads from
the Declined tab. Playable holds STRONG and MILD only. board.verify
partitions the pending tabs the same way, WEAK and the non-live_good
STRONG WATCH cards included, or it would call the app's own tabs a
contradiction.
AND THE TOP ROW NAMES MILD, NOT WEAK (14 Oct: "the box at the top, we
forgot that, next to the strong counter. Replace the weak box at the top
next ROI and Strong with MILD"). The tile counted a tier the board no
longer offers; it now splits the STRONG population by the card's own
claim, the same split `webapp.mild` makes, and reads MILD 35/42 = 83.3%,
needs 1.20, beside STRONG 55/61 = 90.2%.

**A CLAIM UNDER 80% IS AN IMMEDIATE DECLINE.** (14 Oct, on the claim-band
table: "Under 80% claims is an immediate decline rule for me, aren't those
already mostly decline? If some still get through, move them over on this
knowledge.") They were NOT already declined — 123 counted cards sat under
80%, landing 89 of them (72.4%) at a loss on the feed's own best price,
against 83.5% in the 80-85 band and 87.1% at 85+. STRONG can never hold
one (all seven rates at 80%+ carries the claim up with them), but the
watch families could, and the LIVE INPLAY GOOD over branch had no claim
test at all (10 cards, 70%). `webapp.low_claim`, read at first sight like
every other lock; the pill says "declined - claim under 80%". It cost the
record 108 settled cards (1091 counted to 983) and declined 101 pending
ones the day it went in. It is NOT tied to `_MEDBAND_OFF`: a promotion
could never free these, so the band mover does not count them either.

**ONE PRICE ON THE CARD: THE PROFILE'S OWN BUY BAR.** (14 Oct: "Show the
hitrate and minimum odds as the real buy bar. Remove any other shown odds
from the cards, all background rules remain untouched, this just as
display. This will guard my ROI. If I can't buy a market with those odds,
either pre kickoff or live I won't buy. Only show what applies to the
given athena market pick and its card profile.") Under the starred lane:

    🎯 BUY FROM 1.11 · ★ STRONG on U4.5 lands 90.5% on 21

The rate is what THIS profile has done on THIS market (the card's struck
line) over the session's settled counted cards at first sight, and the
price is that record's break-even, rounded up to the cent
(`webapp.MARKET_BAR`, filled once per render by `build_market`, the way
BAND_STATS is). Under MARKET_MIN_N cards on the market it falls back to
the profile's own rate and says so. LIVE INPLAY GOOD NEVER QUOTES ITS
CARD RATE: its bar is the REACHABLE live record (overs 38/48 at 1.30,
green unders 29/32 at 1.15), because the 85% card rate is not what the
live entry delivers.

THE STRICTER OF TWO RECORDS LEADS, AND BOTH ARE NAMED (14 Oct, on a
★ STRONG FROM card whose pill read LIVE INPLAY GOOD while its bar quoted
the first-sight card rate: "make it the stricter one and name both").
LIVE INPLAY GOOD is a FLAG OVER a card's real profile, never a tier of
its own — `live_good` only answers for a tier of strong watch, strong
watch from or strong from — so a ★ STRONG FROM card carrying the flag is
read two ways: its own profile record (95.2% on 21 at first sight, 1.11)
and the live entry's reachable record (90.6% on 32, 1.16). The DEARER
price leads and the other prints under it, because a bar naming the
looser of two records is not a guard. Every bar also says what it is
measured on — "on U4.5" for a lane cell, "· all lanes" for a profile-wide
or live-entry one — so the number is never ambiguous.

AND THE BAR CARRIES A MARGIN (14 Oct: "work in a good ROI margin in the
buy at prices. 5/6% good enough?"). `webapp.BUY_MARGIN` is **5%** on top
of the record's break-even, rounded up to the cent: a break-even price
returns exactly nothing, and the rate behind it is a sample, not a
constant — a cell reading 90% on 21 cards is one bad week from 86%. So
the margin is both the ROI he is buying and the cushion under the
estimate. ★ STRONG on U4.5 reads 1.17 (break-even 1.11), LIVE INPLAY GOOD
overs 1.33 (1.26), MILD on U4.5 1.39 (1.32). One constant; raise it and
every bar moves.

EVERY OTHER PRICE IS OFF THE CARD, which is the point: the locked
first-sight price, the live best and its book, the Unibet quote, the
engine's value price, the tier's "min", and the near-tier "buy at X+" all
used to sit there, and the only one he buys against is the bar. A declined
or settled card shows none. NOTHING BEHIND IT MOVED — the quote file, the
first-sight stamp, every tier, band, decline and record read exactly what
they read before; this is display only, and the prices are still in
config/forward_log.tsv and config/odds_quotes.tsv for logging a bet.

**AND A LIVE BAR ONCE IT KICKS OFF.** (14 Oct: "when match goes live its
original buy from is gone. And I'm not seeing the new live advisor
design.") Both halves are one thing. A card past kickoff has no starred
lane (`best = 0`), so the pre-match bar never attached — and putting it
back would be worse than nothing, because a price measured on cards
bought BEFORE kickoff is not the price to pay at 60' with a goal in. What
sits there now is the live record (`webapp.build_live`, `live_advice`),
measured from config/live_log.tsv joined to the settled counted cards:

    🎯 LIVE BUY FROM 1.17 · U4.5 at 13' with 0 in lands 90.0% on 230

AT THIS MINUTE, WITH THIS MANY GOALS IN, how often has this LANE landed
on cards like this one — five minute buckets, goals capped at 3+, and the
pool is cards whose OWN lane is this lane, because the two differ hugely
(at 60' goalless, O0.5 lands 94% on over-lane cards and 64% on under-lane
ones). Under `LIVE_MIN_N` it falls back to every lane and says "all
lanes". Same +5% margin as the pre-match bar, same thin-cell honesty.

THE PIVOT, when the card's own lane has died (`LIVE_DEAD`, 55%): the
same-side line that is still alive, with its own price — O1.5 at 45-60'
goalless reads 41.2% (2.55) and the pivot names O0.5 at 94.1% (1.12).
SAME SIDE ONLY, and this is not a detail: at 60' goalless the table has
U4.5 at 100%, and naming it would be the board telling him to take the
opposite side of his own card — the one thing his own rules call a wrong
lane. A pivot loosens the line; it never crosses. A candidate must also
beat the dying lane by 10 points, so the suggestion is a real improvement
and its PRICE decides whether to take it.

AND THE RUNNING GATE HAD TO LET THEM IN (14 Oct, on ŠK Slovan Bratislava
v VfB Stuttgart reading "RUNNING - WAS LIVE INPLAY GOOD" from another
tab: "why isn't this one at running"). `running_call` admitted only the
three PRE-KICKOFF marks — strong, normal, watch — and a LIVE INPLAY GOOD
card is 5-15% UNDER the play bar by definition, which is exactly the band
`was_called` calls "no play". So the 14 Oct rule that let these cards onto
Running could never fire: this gate dropped them one step earlier, and
the tab sat empty with eleven matches running. It now admits a card whose
`live_good` is on whatever its frozen mark says — the label means the
record supports buying it live, which is what Running is for.

IT FOLLOWS THE CLOCK, AND THE ORIGINAL CALL SITS UNDER IT (14 Oct, on a
bar reading "at 4'" beside a card showing 21': "the live module is still
the old version. Below it I want its original call from pre kickoff").
The whole live record is embedded in the page (`live_table_js`, keyed
lane|bucket|goals|line) and `tickClocks` rebuilds every live bar every 15
seconds from the card's OWN live span — the one `pollLive` already
patches — so the minute and the score have one source of truth and the
bar is right at 21' though the render happened at 4'. It is still
rendered server-side as well, so it is correct without JS and on the
first paint. The order on a running card is now: the LIVE BUY bar, then
the live ladder, then `pre-kickoff call · <profile> <rate> → <price>`,
dim, which is what the board offered before a ball was kicked. It is not
a price to pay now; the live bar above it is.

A DECLINED CARD GETS NO LIVE BAR EITHER — two of the three cards running
when this shipped were declined on claim, and they correctly showed
nothing.

**THE BAND MOVER: PROFILES MOVE BOTH WAYS, BY THEMSELVES.** (14 Oct:
"Build that rule: 85%+ positive ROI on 30+ promotes. This means it can
check all profiles inside decline (same as we have on the other boards).
Also the other way around, when now playable or watch profiles in their
bandsample start dropping below a good hitrate (ignore ROI in WATCH/LIVE
profiles) they can move to declined.") The band tables had only ever run
on the play boards, so a declined profile's record was measured and never
acted on. `scripts/tier_optimize.py` now reads EVERY profile by gap band
(`webapp.profile_name`, the one classifier the Profiles page also reads)
and writes `move` rows to config/tier_params.tsv:

- **promote** a no-play cell (WEAK, or unlabelled) at **85%+ with a
  positive ROI on 30+** settled cards — `MOVE_UP_HIT`, `MOVE_MIN_N`. It
  leaves decline, returns to the record and reads **PROMOTED · PLAY**
  wherever its price clears the play bar.
- **decline** a **play** cell under **80%** (`MOVE_DOWN_HIT`) whose ROI is
  at or under zero, and a **watch or live** cell under 80% **whatever its
  ROI** — his rule, and the right one: those pills are bought live at a
  price the feed never printed, so their feed ROI says nothing.
- Nothing is permanent. The state is recomputed every run with the mover
  and the WEAK hard rule OFF (`webapp._MOVES_OFF`), so a declined cell
  keeps counting and comes back by itself, and a promoted cell that slips
  reverts the same way.

THE OLDER PROFILE REVIEW NOW FOLLOWS THE SAME ROI RULE (3 Dec, "yes" to
the fix). `scripts/profile_review.py` (28 Sep) declines price cells on
feed ROI, and on 3 Dec it declined the 10%+ under cells on both sides at
85-86% — 67 pending cards off the board, 22 of them LIVE INPLAY GOOD, and
715 settled ones out of the record. `webapp.review_exempt`: a watch or
live card (profile_kind "watch") is neither measured by the review nor
moved by it. LIVE INPLAY GOOD's record went from 196 to 388 cards
(83.8%). The review still judges the play cells and the unlabelled ones.

WHICH CARDS A CELL IS MEASURED ON. Only the ones a promotion would
actually free: a red card never (the tier says avoid — releasing a red
profile is scripts/profile_review.py's job), and nor does a card declined
by the O1.5 band, a strike combo or an unsafe tag, because promoting its
cell would not free it. O1.5 alone holds 30 of the 41 cards sitting in
WEAK's 3-6% over band; counting them would have read that cell as 78.0%
instead of the 90.9% its own 11 cards have.

ON THE FIRST RUN, 14 Oct, NOTHING MOVED: no cell is over or under a bar on
30+ cards. The 3-6% over band he is waiting on stands at 11, 90.9%,
+23.7% — it promotes itself the day it reaches 30 if it holds. Every
no-play cell, and any cell the mover declines, is listed with its record
under **inside decline** at the foot of the Profiles page, because the
table above it counts only the record and a declined cell has no row
there at all.

**★ STRONG FROM JOINS LIVE INPLAY GOOD.** (14 Oct: "those are also cards
i might go in live with".) Its unders need NO green/claim test: that test
exists because a STRONG WATCH card is picked on price alone, while STRONG
FROM has already passed all seven rates at 80%+. It also sits 0-3% under
the bar, not 5-15%, so drift can carry it to the price and goals are not
the only way in — which is the whole reason the STRONG WATCH unders were
a trap. Thin: 24 settled cards, 23 landing, 9 of 10 on the reachable live
subset. It keeps its own ★ STRONG FROM row on the Profiles page.

**MILD: THE SOFT MIDDLE OF STRONG.** (14 Oct, on the one marker left in
the STRONG losses: "82-85% 35/42 = 83.3% +5.5% > Make that MILD".) Split
by the card's own claim, STRONG is two different cards: under 82% lands
88.6%, 85%+ lands 92.3%, and the 82-85% middle lands 35 of 42 — 83.3%,
break-even **1.20**, +5.5% at a feed price. It is where what STRONG still
loses sits: 54% of the losses against 39% of the wins. MILD IS STILL A
PLAY and stays in the record; the pill stops calling it strong and names
the 1.20 its own rate needs. webapp.mild; its own row on Profiles, search
word `tier mild`. The optimizer still measures MILD inside STRONG for the
floor — splitting that is a separate decision.

**TWO BANDS CHANGED SIDES.** (31 Oct, after deliberately sitting out
the tips to watch the table instead: "all the bands were still to tin to
be able to blindly trust it ... I am already seeing that Strong 3-6% is
become MILD and Mild 0-3% under is Strong. You may swap those for me.")
The claim split sorts an all-seven card by what it says about itself;
these two cells said something different, and the gap OPENED as volume
came in rather than closing:

- **★ STRONG · 3–6% over** — 20 cards, 80.0%, +0.9%, break-even 1.25.
  Cumulatively 86% (7) → 93% (14) → 83% (18) → 80% (20). Worse than
  MILD overall (81.9%), and +0.9% at a FEED price is a loss at a book he
  can reach. → **MILD**.
- **MILD · 0–3% under** — 36 cards, 88.9%, +7.9%, break-even 1.12.
  Cumulatively 92% (13) → 86% (22) → 91% (34) → 89% (36). Better than
  STRONG overall (84.0%), and the cheapest cell on the page.
  → **★ STRONG**.

For these two the BAND overrides the claim; every other cell still goes
by claim. `webapp.MILD_BANDS`, `webapp.STRONG_BANDS`, and one test —
`webapp.mild_cell` — which profile_name answers the record with and
mild() answers the pill with, so the two cannot drift. After the swap
STRONG reads 86.2% (+6.5%, break-even 1.16) and MILD 76.8% (−0.9%,
break-even 1.30).

AND THAT LEAVES MILD UNDERWATER, which is his to decide, not mine. A
76.8% tier returning −0.9% at a feed price is what the 10%+ over band
was moved out of STRONG for on 14 Oct. Its drag is one cell: MILD ·
6–10% over, 17 cards at 64.7% and −12.3%. The band mover declines a
play cell under 80% with a non-positive ROI at MOVE_MIN_N = 30, so that
cell declines itself at 30 if it holds — 13 cards away.

HE IS WAITING ON VOLUME, NOT ON A VERDICT. "I still want those bands to
become stronger in volume to start relying more on it." Both moved
cells have swung 14 points across their lives; 6–10% over has swung 23.
Do not read a cell of 20 as settled, and do not quietly re-tune one
because a week went badly — bring him the trajectory and let him call it.

**THE 10%+ OVER BAND LEFT STRONG.** (14 Oct: "move over 10% from STRONG
to weak. ROI and hitrate are negative".) 18 of 25, 72.0%, break-even
1.39, and +0.5% only at a feed price he cannot reach. It is also where
the losses sat: 35% of every STRONG loss against 17% of the wins. It
joins 3-5% under in `STRONG_WEAK_BANDS`, and the strong test is gated on
both at source. STRONG now reads 90 of 103, 87.4%, break-even 1.14.

**WEAK'S U3.5 CELL IS ITS OWN ROW, AND IT CAN EARN STRONG.** (23 Nov,
on the WEAK 10%+ over cell — 107 cards, 74.8%, +4.7% — split by lane:
"This one is really good! U3.5 lane 12 83% +32%. Can we make that its
own seperate band, and once it hits 25 cards and still is above 80%
hitrate, it can promote to strong?") `webapp.WEAK_U35` is a profile of
its own: a WEAK card (either route in) whose struck lane is U3.5 and
whose band is 10%+ over. It is still declined and still counts inside
decline; WEAK 10%+ over keeps the other 95 (73.7%, +1.2%). It promotes
on ITS OWN bar, not the mover's: **25 settled cards at 80%+, ROI not
asked** (`WEAK_U35_UP_N`, `WEAK_U35_UP_HIT`), and the pill then reads
★ STRONG · PLAY. Under the bar again, it goes back by itself.

THREE MORE CELLS GOT THE SAME BAR THE SAME DAY (23 Nov: "still very
thin, but as soon as those go to 25 cards and stay around the same
level (80%+), it can promote just as we did with U3.5"):
unlabelled plain play · 3–6% over (14, 92.9%, +11.8%), WEAK · 3–6% over
(14, 85.7%, +16.3%) and unlabelled plain play · 0–3% over (19, 89.5%,
+10.2%). `webapp.STRONG_FAST_CELLS` holds all four (the U3.5 cell
included); each promotes to ★ STRONG at `STRONG_FAST_N` (25) and
`STRONG_FAST_HIT` (80%), ROI not asked, and goes back by itself. The
Profiles page's inside-decline row shows the count against 25.

WHAT THE 12 ARE, said when it was built: 10 all-seven, 2 with fewer
than seven rates (both Championship, Cardiff); 7 are Série B matches
with Ponte Preta in them, three stamped at 1.79-1.99, which carry most
of the +32%. A thin cell leaning on one club and three long prices —
watch the next 13 before reading the rate as the cell's.

**HIS METHOD: THE CLASS RATE, THEN WAIT FOR THE PRICE.** (5 Oct: "All is
moot. As we have found out how all cards are performing, that's the only
number that counts. Each time and band is measured, that's the only rate
I'm counting on. So whatever happens, I'm just waiting for the good prices
for those classes.") He buys a card's locked profile and gap-band record
at whatever moment the price is right, pre-match or live. Do not argue an
in-play bet against the live game state; judge it on the card's class and
band record and the price paid, like any other leg.

## The books he can actually reach

"1xBet and Tonybet and often Unibet are the prices I most likely see
and can find" (27 Sep). Pinnacle holds the best price on 36% of stamped
cards and he cannot use it, so EVERY ROI computed from the feed's best
price is optimistic for him. Measured: where the best price sat at a
book he can reach, the cards return 5 to 10 points WORSE per band than
where it sat somewhere he cannot. Quote feed-best ROI as what the
market offered, never as what he would have got.

## What he has asked not to be told

- **Bankroll.** "I hold bank roll on 2 accounts. So ignore my bankroll
  statusses." A screenshot shows one book's wallet, never the roll.
  Never infer a bankroll or size a stake from a balance.

## Facts that decide how a bet is logged

- **The singles unit is €1.15** unless he says otherwise. Column 8 of
  config/bets.tsv is the stake and is required.
- **Every slip he sends is a PLACED bet — log it.** (15 Oct, on a TOTO
  compact "voorspellingen" overview read as an unplaced builder: "Toto is
  placed around 1.15. That overview is just more compact. Handle my slips
  always as placed ones.") The "PLAATS"/place button and "Je maakt kans
  op" total in TOTO's compact view are not proof it is unplaced — it is
  placed at the €1.15 unit. Never hold a slip back as a draft; log it and
  run the wrong-lane check as always.
- **Price the line he actually bought**, not the card's rung, when they
  differ. The buy-from bar must be recomputed on his line.

## Cards nothing ever graded

- **A STUCK CARD IS CLEANED UP BY A JOB, NOT BY HAND.** (14 Oct: "make an
  automatic workflow that cleans up cards that never showed livescores and
  therefore stayed stuck".) The sweep asks ESPN for the board day and the
  day either side; a card it cannot find is left untouched and then sits
  unsettled for ever — a frozen call on Running days after the whistle,
  and board.verify's four-hour rot check failing every other job until a
  person typed a score. `scripts/stuck.py`, in the twice-daily
  `.github/workflows/cleanup.yml`, answers every card 12 hours past
  kickoff with no result:
  - **asks again, WIDE** — seven days either side, same slugs, same club
    resolver — and grades a final it finds through `sweep.grade_cells`,
    the same grader the sweep and the hand path use (extra time comes off
    the scoreline the same way, and a drift of more than a day is noted on
    the row as `[played <date>]`);
  - **closes a fixture the feed says was postponed, cancelled or MOVED**
    as `FT — postponed (<why>), off the board until the fill re-adds it`
    (13 Nov: "live watch board still holds a lot of postponed cards,
    remove them. Automatic card filler will bring them back when a new
    date has been given"). It used to be held unsettled under the `PP`
    mark until a person re-dated it, which nobody did. Closed is settled:
    off every pending tab, no tally, no hit rate, no ROI. The live sweep
    does the same the moment ESPN says postponed, and the cleanup job
    closes any row still held under the old mark. `feedslate._on_board`
    ignores a closed row at any OTHER date, so the fill makes a fresh
    card when the feed lists the match again; at its OWN date the closed
    row still blocks, because the feed keeps listing a postponed match at
    its old kickoff for a while. THE KICKOFF COLUMN IS NEVER REWRITTEN — a card's
    first-sight stamp is keyed on (date, fixture), so moving the date
    would orphan its locked lane, tier and band;
  - **parks what nothing carries at all** (nine board codes have no ESPN
    slug: Poland, Algeria, the friendlies, Greece and the rest) as
    `FT — no source (why)`, which board.Fixture.settled reads as
    finished-with-nothing-to-grade: off pending, off Running, no tally, no
    hit rate, no ROI. Logged to `config/unreached.tsv` with its kickoff
    and whether a bet is held.
  NOTHING IS EVER GRADED FROM A GUESS: a score comes from the feed by the
  same resolver and the same final test the sweep uses, or not at all.
  Every answer is provisional — a parked or moved row is re-asked for ten
  days, so a late-published or re-played match is graded by the job. A
  parked card can still be finished by hand, `sweep.py --set "Home v
  Away" 2-1`, which grades it properly; the first thing to look at is
  anything in unreached.tsv with a bet held, because that bet stays open
  until a score is typed. On the first run, 14 Oct, the one stuck card
  (Atlético Nacional v Deportivo Pasto, 11 Oct) turned out to be MOVED —
  the feed has it on the 14th — and the board rendered without
  --allow-stale for the first time in weeks.

## Cards the board never made

- **A CUP ENTRANT RESOLVES BY ITS DOMESTIC RECORD.** (14 Oct, two
  Champions League cards missing from the board: "fix it however you think
  best. Just along those matches come in correctly and give its true
  tip.") The fill only makes a card when the engine can resolve BOTH clubs
  against THAT COMPETITION's own store, and it never guesses. Como, LASK
  and Real Betis are not in the UCL store; Crystal Palace, Sunderland,
  Bournemouth, Monaco, Getafe, Brighton, Copenhagen, Twente and Freiburg
  are not in the UEL's or the UECL's — a club playing its first tie in a
  competition cannot be. **Twenty-one cup fixtures in one week were being
  refused in silence.** `ingest_board._resolve` has a fourth step now: for
  a code in `CUPS`, every domestic store is a sibling, asked through its
  own HAND-WRITTEN alias and the store's own fold, compared EXACTLY. The
  engine was built for this — `cup_composite`'s club strength is
  `league_rating + 0.8 x (domestic PPG - 1.45) + 0.3 x own_cup_form`, and
  own_cup_form is OMITTED under six cup matches — so the card prices from
  the club's domestic record, which is what it should do.
  NO FUZZY PASS ACROSS BORDERS, and this is the whole safety of it:
  `features._aliased` ends with a fuzzy match against the spellings a
  league's fold consumed, which is safe inside that league and lethal
  outside it — asked about **Inter Club d'Escaldes**, the Italian store
  answered **FC Internazionale Milano**. Only the two statements that
  cannot guess are used. Four aliases were added for real spelling
  variants (LASK Linz, Brighton & Hove Albion, FC Twente '65, Aarhus,
  St Truiden).
  WHAT STILL REFUSES IS RIGHT TO: seven fixtures whose clubs come from
  leagues the engine has no store for at all (Serbia, Albania, Andorra,
  Lithuania, Georgia, Cyprus, the Portuguese second tier). There is no
  history to price them with, and the refusal is the answer.
  AND THE REFUSALS ARE NOW A FILE, `config/unresolved.tsv`, rewritten by
  every fill run — a live list of what the board is missing, because a
  line in a workflow log is how this hid for a month. Of the 14 fixtures
  the fix recovered, 7 took a real tip and 7 abstained on thin history,
  which is the engine answering honestly rather than the board going
  blank.

## Season restarts

- **A RESULT IS FILED BY ITS OWN DATE.** (8 Dec, "yes" to the fix, on
  "are we prepared for season restarts?") The store keeps one file per
  league per season, and the season list was hand-written, ending at
  2026 / 2026-27; every new result went under its last key. From 1 Jan
  the 23 calendar-year leagues (Brazil, Argentina, MLS, Japan, the
  Nordics, most of South America, the internationals) would have filed
  2027 under 2026 — table position and season stage reading one season
  that never ended, and topup_espn fetching 2026 for ever. Now
  `LeagueSource.season_of(date)` decides (calendar year, or July-to-June),
  `default_seasons` and `all_seasons` follow today's date, and
  ingest_board and topup_espn write each row into its own season's file,
  creating the new one on its first result. The same day, 16 files
  carrying the wrong kind of label were folded into the right ones (162
  August-September results of ten calendar-year leagues had gone into
  "2026-27"; five Brazil Série A matches had been stored twice).

## Archiving a session

- **Keep the odds with the cards.** (1 Oct, on finding the older archives
  hold boards and bets but no prices: "whenever this session gets
  archived keep the odds these cards had in store as well".) An archived
  session folder carries, beside its README, bets and fixtures:
  `config/forward_log.tsv` (every card's first-sight best price, book,
  consensus and play bar — the record the band tables are built on),
  `config/odds_quotes.tsv` (the last quote snapshot, with the three best
  books), and `config/bets.tsv` (the prices actually paid). Copied whole,
  never trimmed, so a later build can be re-priced against the real
  quotes of the time rather than prices derived from the 2.5 market.

## Grading by hand

- **Three sources, never one.** Never set a score from a single page;
  prefer sources that name the scorers. This applies to dates as much as
  to scores — two of the three cards hand-checked on 24 Sep turned out to
  be mis-dated rather than ungraded.

## Engine and repo rules that predate this file

- **Odds never enter the prediction path.** The feed prices cards; it
  never informs the engine.
- `config/league_hitrates.tsv` and `config/guard_slices.tsv` are ENGINE
  inputs. Do not recompute them for display.
- **No model identifiers** in commit messages, PR titles or bodies, code
  comments, or anything else pushed to the repository. Chat replies only.
- **Work directly in `main`.** (28 Sep: "always directly work in main".)
  Check out `main`, commit there, push to `main`. No session branch.
- **Everything is locked at first sight.** (4 Oct: "everything must get
  locked as soon as a card comes in. That gives a clear line that always
  is rated and measured with: max price from the moment the card gets in.
  Otherwise we keep doubting how much was profile A or B ... no matter
  where the card ends up.") A card's lane is rated on the feed's best
  price and the play bar stamped the FIRST time the board saw it
  (config/forward_log.tsv): tier, gap band, play or no play, the
  price-reading declines and the record all read that, before kickoff and
  after, and never move — whatever the price does later, and whether or
  not he holds a bet. The live quote is shown as information only, and a
  card's "from" price is buy guidance, not a way to change its profile.
  This replaced the same day's "a play stays a play" lock
  (config/play_lock.tsv is kept as history, no longer read).
  AND "ALL SEVEN RATES" IS LOCKED TOO (3 Dec, "yes" to the fix). It was
  the one reading still re-made from the bank on every render, so a
  finished card could change profile as its league's history filled in:
  113 settled cards moved between 23 Nov and 3 Dec, and cells shrank by
  themselves (plain play 0–3% over went 19 → 15 when five Russian cards
  turned all-seven). `webapp.all_seven` now keeps the first answer in
  `config/seven_lock.tsv` (merged as a union by .gitattributes, first
  answer wins). Cards settled before 3 Dec carry the 3 Dec reading — the
  original one was never stored — so nothing moved the day it went in.
  ONE EXCEPTION (4 Oct): a card no book has quoted that he bets on
  pre-kickoff takes the price he paid as its first-sight stamp
  (webapp.stamp_bets, book "<book> (his bet)").
- **Unquoted leagues are priced from Unibet (NL).** (4 Oct: "can't you use
  that for any other missing league without quotes?") Where the odds feed
  has no market, scripts/kambi.py reads the Total Goals ladder from
  Unibet's own (Kambi) offering API, inside the normal quote refresh: book
  "Unibet (NL)", one book, .5 lines only. Leagues in kambi.PATHS: NED-D2,
  COL-PA, PER-L1, INT-CONCACAF.
- **TOTO is a book on every card it prices.** (4 Oct: "TonyBet can
  sometimes price better ... also TOTO has good ones.") scripts/toto.py
  reads TOTO's Total Goals ladder (sport-api.toto.nl) for 40 board leagues
  inside the quote refresh; where it beats the feed it becomes the lane's
  best price and book, so a new card's first-sight stamp can be TOTO's.
  TonyBet is not read yet (its API filter could not be confirmed).
- PRE-ALFA 2: the engine and its rules are not touched while the run is
  live, except where he explicitly overrides it. Measure freely; changing
  a rule is his call.
