from __future__ import annotations

from dataclasses import dataclass

from ai_worker.schemas import FinOpsMetadata

# USD per 1,000,000 tokens
MODEL_PRICING_PER_1M_TOKENS: dict[str, tuple[float, float]] = {
    "gemini-3.5-flash-lite": (0.075, 0.30),
    "gemini-2.5-flash-lite": (0.075, 0.30),
    "gemini-2.5-flash": (0.15, 0.60),
}


@dataclass(frozen=True)
class TokenUsage:
    input_tokens: int
    output_tokens: int


def calculate_cost_usd(model: str, input_tokens: int, output_tokens: int) -> float:
    if input_tokens < 0 or output_tokens < 0:
        raise ValueError("Token counts must be non-negative.")

    input_rate, output_rate = MODEL_PRICING_PER_1M_TOKENS.get(model, (0.075, 0.30))
    cost = (input_tokens / 1_000_000.0) * input_rate + (output_tokens / 1_000_000.0) * output_rate
    return round(cost, 8)


def build_multimodal_finops(
    model: str,
    input_tokens: int,
    output_tokens: int,
    latency_ms: float,
) -> FinOpsMetadata:
    return FinOpsMetadata(
        model=model,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        total_tokens=input_tokens + output_tokens,
        finops_cost_usd=calculate_cost_usd(model, input_tokens, output_tokens),
        latency_ms=round(latency_ms, 3),
    )


def build_zero_cost_finops(latency_ms: float) -> FinOpsMetadata:
    return FinOpsMetadata(
        model=None,
        input_tokens=0,
        output_tokens=0,
        total_tokens=0,
        finops_cost_usd=0.0,
        latency_ms=round(latency_ms, 3),
    )
