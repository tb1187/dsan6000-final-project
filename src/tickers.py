"""Ticker universe and matching rules shared by the EDA and the Spark job."""
import csv
from pathlib import Path

SYMBOL_FILE = Path(__file__).resolve().parents[1] / "data" / "nasdaqtraded.txt"

# Real symbols that are nearly always ordinary words / WSB slang in capitals.
# They still count when written as a cashtag ($ON).
STOP = set("""A ALL AM AN ANY ARE AS AT BE BEAT BIG BRO BUY BY CAN CASH CEO CFO DD DO EDIT EOD EVER FOR FREE
FUN GET GO GOOD HAS HE HF HOLD HOPE HUGE IF IM IN IPO IT ITM JUST LFG LIFE LINE LOVE LOW MAN ME MOON
NEW NEXT NOW OF OLD ON ONE OPEN OR OTM OUT PLAY PM POST PUMP REAL RH RUN SAFE SAVE SEE SELL SHORT SO STAY
TD TELL THE TO TRUE TV UK UP UPS USA USD USE VERY WAY WE WELL WHO WSB YOLO YOU""".split())
# Added after reviewing the EDA sample: symbols written in capitals 40+ times but as a
# cashtag under 1% of the time (real tickers are cashtagged 5-40% of the time).
# Kept as tickers despite that: SOFI ARKF ARKW UAL USO VOO SMH.
STOP |= set("""HERE DON TIME HELP WTF HODL WANT PSA IG APP COIN KNOW OC WAR EU MUST MARS WEEK GAME PUSH IMO LIVE
HIGH MADE TILL MOVE PC RISE AI PAY OWN SAY TOP UI DIPS LOT OI FLY FUND HOOD HARD VS AINT RC EPS HIS
WS MF EAT PR YALL AMA HQ CC TOS FTW PS IRS DEEP AWAY SURE NYC TIL BOT PDT MSM BULL BOOM PRE GAIN AKA
FAST NASA SUB YEAR RBC MC HOUR DC YO CD EASY MA AIN NYT CARE NICE ARMY SUN LIFT WAVE JOB MAX GL MS
INFO GF ST AGO CPU WH VOTE SKY IP SA SHE BC GOP STEP KIDS QUIT TP DTE RULE TX TECH ROCK RB ASX EYES
PICK HAIL IVE CDC SH LAND MIND PLUS SAC COM TOWN HERO CFA ARM BROS CHAT TAX WOLF TY THC FACT TRON
RENT FOX COOL CALM LOAN XYZ CRY NEAR III SOAR VC TEST DUTY MD MASS HR ARMS GRAB AD SPAM GROW""".split())

# Stopgap for symbols active in 2020-21 that are missing from today's listing (delisted,
# merged or renamed). To be replaced by a proper point-in-time symbol history.
DELISTED = set("""APHA BBBY CCIV CTRM EXPR FB GNUS HCMC IDEX NAKD NKLA RIDE SENS SQ TWTR WISH WKHS XSPA ZOM""".split())


def load_symbols(path=SYMBOL_FILE):
    """Alphabetic, non-test symbols from the NASDAQ Trader directory, plus DELISTED."""
    with open(path, newline="") as f:
        rows = [r for r in csv.DictReader(f, delimiter="|") if r.get("Test Issue") == "N"]
    return sorted({r["Symbol"] for r in rows if r["Symbol"].isalpha() and r["Symbol"].isupper()} | DELISTED)
