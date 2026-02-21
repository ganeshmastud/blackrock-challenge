
from datetime import datetime
import math
DATE_FMT = "%Y-%m-%d %H:%M:%S"


def parse_dt(s: str) -> datetime:
    return datetime.strptime(s.strip(), DATE_FMT)

def ceiling_100(amount: float) -> float:
    return math.ceil(amount / 100) * 100

def calc_remanent(amount: float, ceil: float) -> float:
    return ceil - amount
