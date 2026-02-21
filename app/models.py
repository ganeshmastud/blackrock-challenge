from pydantic import BaseModel
from typing import List, Optional


class RawTransaction(BaseModel):
    date: str
    amount: float

class EnrichedTransaction(BaseModel):
    date: str
    amount: float
    ceiling: float
    remanent: float

class ParseRequest(BaseModel):
    transactions: List[RawTransaction]

class ParseResponse(BaseModel):
    transactions: List[EnrichedTransaction]

class ValidatorTransaction(BaseModel):
    date: str
    amount: float
    ceiling: float
    remanent: float

class InvalidTransaction(BaseModel):
    date: str
    amount: float
    ceiling: float
    remanent: float
    message: str

class ValidatorRequest(BaseModel):
    wage: float
    transactions: List[ValidatorTransaction]

class ValidatorResponse(BaseModel):
    valid: List[ValidatorTransaction]
    invalid: List[InvalidTransaction]
    duplicates: Optional[List[ValidatorTransaction]] = None

class QPeriod(BaseModel):
    fixed: float
    start: str
    end: str

class PPeriod(BaseModel):
    extra: float
    start: str
    end: str

class KPeriod(BaseModel):
    start: str
    end: str

class FilterRawTransaction(BaseModel):
    date: str
    amount: float

class FilteredTransaction(BaseModel):
    date: str
    amount: float
    ceiling: float
    remanent: float
    inKPeriod: bool

class FilterInvalidTransaction(BaseModel):
    date: str
    amount: float
    message: str

class FilterRequest(BaseModel):
    q: List[QPeriod]  = []
    p: List[PPeriod]  = []
    k: List[KPeriod]  = []
    wage: float
    transactions: List[FilterRawTransaction]

class FilterResponse(BaseModel):
    valid: List[FilteredTransaction]
    invalid: List[FilterInvalidTransaction]