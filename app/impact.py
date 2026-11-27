"""Compatibility facade for rack failure-impact calculations.

The implementation lives in :mod:`app.rack_impact`; this module re-exports the
most likely entry-point names so direct Python callers have a stable import.
"""

from __future__ import annotations

from typing import Any, Mapping

from .rack_impact import (
    canonical_rack,
    canonicalize_node_racks,
    evaluate_rack_impact,
    extract_node_rack_values,
    resolve_rack_pair,
)

__all__ = [
    "calculate_impact",
    "calculate_rack_impact",
    "compute_failure_impact",
    "evaluate_rack_impact",
    "query_rack_impact",
    "resolve_rack_pair",
    "canonical_rack",
    "canonicalize_node_racks",
    "extract_node_rack_values",
]


def calculate_rack_impact(
    *,
    stripes: list[Mapping[str, Any]] | Mapping[str, int] | None = None,
    k_by_stripe: Mapping[str, int] | None = None,
    shard_pool: Mapping[str, list[Mapping[str, Any]]] | None = None,
    node_racks: Mapping[str, Any] | None = None,
    racks: tuple[str, str] | list[str] | None = None,
    rack_a: str | None = None,
    rack_b: str | None = None,
    stripe_order: list[str] | None = None,
    **_: Any,
) -> dict[str, Any]:
    """Compute impact from plain Python data.

    ``stripes`` may be either a mapping ``{stripe_id: k}`` or a list of stripe
    documents containing ``stripe_id``/``k``.  ``node_racks`` may use raw rack
    values (they are canonicalized here).
    """

    if racks is None:
        if rack_a is None or rack_b is None:
            raise ValueError("two racks are required (racks=[a, b] or rack_a=/rack_b=)")
        racks = (rack_a, rack_b)

    if k_by_stripe is None:
        k_by_stripe = {}
        if isinstance(stripes, Mapping):
            k_by_stripe = {str(k): int(v) for k, v in stripes.items()}
        elif stripes:
            for stripe in stripes:
                sid = stripe.get("stripe_id") or stripe.get("id") or stripe.get("name")
                k = stripe.get("k") or stripe.get("k_value") or stripe.get("threshold")
                if sid is not None and k is not None:
                    k_by_stripe[str(sid)] = int(k)

    pool = shard_pool or {}
    raw_racks = node_racks or {}
    canonical = canonicalize_node_racks(raw_racks)
    if stripe_order is None and stripes and not isinstance(stripes, Mapping):
        stripe_order = [
            str(s.get("stripe_id") or s.get("id") or s.get("name"))
            for s in stripes
            if isinstance(s, Mapping)
        ]

    return evaluate_rack_impact(
        shard_pool=pool,
        k_by_stripe=k_by_stripe,
        node_racks=canonical,
        racks=racks,
        stripe_order=stripe_order,
    )


# Friendly aliases.
calculate_impact = calculate_rack_impact
compute_failure_impact = calculate_rack_impact
query_rack_impact = calculate_rack_impact
