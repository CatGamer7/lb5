from pydantic import BaseModel, Field
from typing import List, Dict, Any, Optional


class AggregateRequest(BaseModel):
    urls: List[str]
    repeats: int = Field(..., gt=0)
    strategy: str = Field("fixed")
    max_concurrent: int = 3
    timeout_sec: float = 5.0

class ResultEntry(BaseModel):
    url: str
    status: Optional[int] = None
    data: Optional[Any] = None
    error: Optional[str] = None
    timeout: Optional[bool] = None
    elapsed_ms: float

class Summary(BaseModel):
    total: int
    successful: int
    failed: int
    total_time_ms: float
    strategy_used: str
    concurrent_used: int

class AdaptiveStatsEntry(BaseModel):
    success_rate: float
    avg_ms: float
    adjusted_concurrency: int

class AggregateResponse(BaseModel):
    request_id: str
    results: List[ResultEntry]
    summary: Summary
    adaptive_stats: Optional[Dict[str, AdaptiveStatsEntry]] = None
