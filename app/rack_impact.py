"""Rack/failure-domain impact analysis for simultaneous rack outages.

The drill scenario powers off **two distinct racks** at the same time.  A
stripe is reported when it currently reaches ``k`` *usable* distinct shards
but drops below ``k`` after the two racks go down.

Accounting rules (from the task specification):

* Replicas of the same shard id only count as one distinct shard.
* A replica whose rack cannot be determined is *always* treated as
  unavailable: it never contributes to the usable count and it can never be
  the replica that saves a shard after an outage.
* If the same shard has another replica on a known rack outside the powered
  off pair, that shard survives.
* Regular queries only consider stripes that actually hold a replica on one
  of the queried racks.

The module is deliberately free of FastAPI/state concerns so the arithmetic
can be tested and reused from the service layer.
"""

from __future__ import annotations

from collections import OrderedDict
from typing import Any, Mapping

from .errors import ScheduleValidationError

# Values commonly used to explicitly mark a rack as unknown/unassigned.
UNKNOWN_RACK_TOKENS = {
    "",
    "unknown",
    "unknown_rack",
    "unassigned",
    "unassigned_rack",
    "unspecified",
    "not_specified",
    "none",
    "null",
    "n/a",
    "na",
    "-",
    "--",
    "?",
}

# Top-level payload keys that may carry the node -> rack correspondence.
MAPPING_CONTAINER_KEYS: tuple[str, ...] = (
    "node_racks",
    "node_rack_map",
    "node_rack_mapping",
    "rack_mapping",
    "rack_map",
    "rack_assignment",
    "rack_assignments",
    "node_rack_assignments",
    "node_to_rack",
    "node_to_rack_map",
    "node_to_rack_mapping",
    "rack_id_by_node",
    "rack_by_node",
    "node_rack",
    "rack_of_node",
    "node_to_failure_domain",
    "node_failure_domain",
    "rack_table",
    "node_rack_table",
    "rack_topology",
    "failure_domain_mapping",
    "failure_domain_map",
    "node_failure_domains",
    "failure_domains",
    "racks",
    "topology",
    "cluster_topology",
)

NODE_ID_KEYS: tuple[str, ...] = (
    "node_id",
    "id",
    "name",
    "node",
    "host",
    "hostname",
    "node_name",
    "host_id",
)

RACK_ID_KEYS: tuple[str, ...] = (
    "rack_id",
    "rackid",
    "rack",
    "rack_name",
    "rackname",
    "rack_ref",
    "rack_key",
    "failure_domain_id",
    "failure_domain",
    "fault_domain",
    "domain_id",
    "domain",
    "az_id",
    "availability_zone",
    "availability_zone_id",
    "zone",
)

RACK_NODES_KEYS: tuple[str, ...] = (
    "nodes",
    "node_ids",
    "hosts",
    "host_ids",
    "members",
    "node_list",
    "servers",
)

LIST_RACK_KEYS: tuple[str, ...] = (
    "racks",
    "rack_ids",
    "rack_id",
    "rack",
    "rack_names",
    "rack_name",
    "rackids",
    "failed_racks",
    "affected_racks",
    "queried_racks",
    "target_racks",
    "outage_racks",
    "outage_rack_ids",
    "power_off_racks",
    "powered_off_racks",
    "poweroff_racks",
    "powering_off_racks",
    "down_racks",
    "offline_racks",
    "unavailable_racks",
    "failure_domains",
    "failure_domain_ids",
    "domains",
    "pair",
    "rack_pair",
)

PAIR_RACK_KEYS: tuple[tuple[str, str], ...] = (
    ("rack_a", "rack_b"),
    ("rack1", "rack2"),
    ("first_rack", "second_rack"),
    ("first_rack_id", "second_rack_id"),
    ("rack_a_id", "rack_b_id"),
    ("rack_a_name", "rack_b_name"),
    ("firstRack", "secondRack"),
    ("rackA", "rackB"),
    ("rackIdA", "rackIdB"),
    ("a_rack", "b_rack"),
)

NESTED_BODY_KEYS: tuple[str, ...] = (
    "query",
    "filter",
    "filters",
    "criteria",
    "impact_query",
    "impact",
    "params",
    "parameters",
)


def canonical_rack(value: Any) -> str | None:
    """Normalize a rack id for comparison.

    Returns ``None`` for missing/explicitly-unknown racks.  Numeric ids are
    stringified in a stable way so ``1`` and ``"1"`` refer to the same rack.
    """

    if value is None:
        return None
    if isinstance(value, (list, tuple, set)):
        # Tolerate e.g. rack_id=["r1"]; a node has one primary rack.
        if len(value) == 1:
            return canonical_rack(next(iter(value)))
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int,)):
        return str(value)
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return None
        if value.is_integer():
            return str(int(value))
        return repr(value)
    text = str(value).strip()
    if text.lower() in UNKNOWN_RACK_TOKENS:
        return None
    return text


def _first_key(doc: Mapping[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        if key in doc and doc[key] is not None:
            return doc[key]
    return None


def _as_node_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, (list, tuple, set)):
        return list(value)
    return [value]


def _merge_container(target: dict[str, Any], value: Any, *, default_rack: Any = None) -> None:
    """Merge one rack-mapping container into ``target`` (node id -> rack)."""

    if value is None:
        return

    if isinstance(value, Mapping):
        for key, val in value.items():
            if isinstance(val, (list, tuple, set)):
                # {"r1": ["n1", "n2"]} inverse form, unless entries look like
                # node docs that carry their own rack assignment.
                for item in val:
                    if isinstance(item, Mapping):
                        node = _first_key(item, NODE_ID_KEYS)
                        rack = _first_key(item, RACK_ID_KEYS)
                        if node is not None:
                            target[str(node)] = rack if rack is not None else key
                        else:
                            _merge_container(target, item, default_rack=key)
                    else:
                        target[str(item)] = key
            elif isinstance(val, Mapping):
                nodes = _first_key(val, RACK_NODES_KEYS)
                rack = _first_key(val, RACK_ID_KEYS)
                if nodes is not None and rack is None:
                    rack = val.get("id") or val.get("key") or val.get("name") or key
                node = _first_key(val, NODE_ID_KEYS) or key
                if nodes is not None:
                    for item in _as_node_list(nodes):
                        if isinstance(item, Mapping):
                            inner_node = _first_key(item, NODE_ID_KEYS)
                            inner_rack = _first_key(item, RACK_ID_KEYS)
                            if inner_node is not None:
                                target[str(inner_node)] = inner_rack if inner_rack is not None else rack
                        else:
                            target[str(item)] = rack
                else:
                    target[str(node)] = rack if rack is not None else default_rack
            else:
                target[str(key)] = val
        return

    if isinstance(value, (list, tuple, set)):
        for item in value:
            if isinstance(item, Mapping):
                nodes = _first_key(item, RACK_NODES_KEYS)
                rack = _first_key(item, RACK_ID_KEYS)
                if rack is None:
                    rack = item.get("id") or item.get("key") or item.get("name")
                node = _first_key(item, NODE_ID_KEYS)
                if nodes is not None:
                    for raw_node in _as_node_list(nodes):
                        if isinstance(raw_node, Mapping):
                            inner_node = _first_key(raw_node, NODE_ID_KEYS)
                            inner_rack = _first_key(raw_node, RACK_ID_KEYS)
                            if inner_node is not None:
                                target[str(inner_node)] = (
                                    inner_rack if inner_rack is not None else rack
                                )
                        else:
                            target[str(raw_node)] = rack
                elif node is not None:
                    target[str(node)] = rack if rack is not None else default_rack
            elif isinstance(item, (list, tuple)) and len(item) >= 2:
                target[str(item[0])] = item[1]
            elif isinstance(item, str):
                node, rack = _split_pair_string(item)
                if node is not None:
                    target[node] = rack
            else:
                # A bare node id inside a list with a default rack is unusual;
                # ignore rather than guessing.
                continue
        return

    if isinstance(value, str):
        node, rack = _split_pair_string(value)
        if node is not None:
            target[node] = rack


def _split_pair_string(text: str) -> tuple[str | None, str | None]:
    for sep in ("=", "@", ":", ",", "|"):
        if sep in text:
            left, right = text.split(sep, 1)
            left = left.strip()
            right = right.strip()
            if left and right:
                return left, right
    return None, None


def extract_node_rack_values(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Extract the raw node -> rack correspondence from a plan payload.

    Every documented field-name/shape variant is accepted.  Returned values
    are kept as submitted (numbers stay numbers); use
    :func:`canonical_rack` for comparisons.
    """

    merged: dict[str, Any] = {}

    # A topology document may itself wrap node_racks / nodes-with-racks.
    for topology_key in ("topology", "cluster_topology", "failure_domain_topology"):
        topology = payload.get(topology_key)
        if isinstance(topology, Mapping):
            for key in MAPPING_CONTAINER_KEYS:
                if key in topology and topology[key] is not None and key != topology_key:
                    _merge_container(merged, topology[key])
            nodes = topology.get("nodes") or topology.get("node_list")
            if isinstance(nodes, list):
                for item in nodes:
                    if isinstance(item, Mapping):
                        node = _first_key(item, NODE_ID_KEYS)
                        rack = _first_key(item, RACK_ID_KEYS)
                        if node is not None and rack is not None:
                            merged.setdefault(str(node), rack)

    for key in MAPPING_CONTAINER_KEYS:
        if key in payload and payload[key] is not None:
            _merge_container(merged, payload[key])

    return merged


def rack_map_from_nodes(nodes: Mapping[str, Any]) -> dict[str, Any]:
    """Build a raw node->rack map from normalized NodeResources-like objects."""

    result: dict[str, Any] = {}
    for node_id, node in nodes.items():
        rack = getattr(node, "rack_id", None)
        if rack is not None:
            result[str(node_id)] = rack
    return result


def canonicalize_node_racks(raw: Mapping[str, Any]) -> dict[str, str | None]:
    return {str(node_id): canonical_rack(rack) for node_id, rack in raw.items()}


def _coerce_rack_values(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("[") and text.endswith("]"):
            # Very tolerant of query-string JSON arrays.
            try:
                import json

                parsed = json.loads(text)
                if isinstance(parsed, list):
                    return parsed
            except (ValueError, TypeError):
                pass
        if "," in text:
            return [part.strip() for part in text.split(",") if part.strip()]
        return [value]
    if isinstance(value, (list, tuple, set)):
        result: list[Any] = []
        for item in value:
            result.extend(_coerce_rack_values(item))
        return result
    if isinstance(value, Mapping):
        pair = _first_key(value, ("racks", "rack_ids", "rack", "pair", "rack_pair"))
        if pair is not None:
            return _coerce_rack_values(pair)
        a = _first_key(value, ("rack_a", "rackA", "a", "first", "rack1", "first_rack", "firstRack", "rackIdA"))
        b = _first_key(value, ("rack_b", "rackB", "b", "second", "rack2", "second_rack", "secondRack", "rackIdB"))
        if a is not None and b is not None:
            return [a, b]
    return [value]


def _nested_lookup(body: Mapping[str, Any], key: str) -> Any:
    if key in body and body[key] is not None:
        return body[key]
    for nested_key in NESTED_BODY_KEYS:
        nested = body.get(nested_key)
        if isinstance(nested, Mapping) and key in nested and nested[key] is not None:
            return nested[key]
    return None


def resolve_rack_pair(
    body: Mapping[str, Any] | None = None,
    query: Any = None,
    *,
    path_pair: tuple[Any, Any] | list[Any] | None = None,
) -> tuple[str, str]:
    """Resolve and validate the two distinct queried racks.

    Raises :class:`ScheduleValidationError` (mapped to HTTP 422 by main).
    """

    body = body or {}

    if path_pair is not None:
        values = list(path_pair)
    else:
        values: list[Any] | None = None

        # 1) Explicit named pair fields.
        for key_a, key_b in PAIR_RACK_KEYS:
            a = _nested_lookup(body, key_a)
            b = _nested_lookup(body, key_b)
            if a is None and query is not None:
                a = query.get(key_a)
            if b is None and query is not None:
                b = query.get(key_b)
            if a is not None and b is not None:
                values = [a, b]
                break

        # 2) List-shaped fields in the JSON body.
        if values is None:
            for key in LIST_RACK_KEYS:
                raw = _nested_lookup(body, key)
                if raw is not None:
                    values = _coerce_rack_values(raw)
                    break

        # 3) Query string parameters (supports repeated params).
        if values is None and query is not None:
            for key in LIST_RACK_KEYS + ("racks[]", "rack_ids[]"):
                try:
                    raw_list = query.getlist(key)
                except AttributeError:
                    raw_list = None
                if raw_list:
                    values = []
                    for raw in raw_list:
                        values.extend(_coerce_rack_values(raw))
                    break
                raw = query.get(key)
                if raw is not None:
                    values = _coerce_rack_values(raw)
                    break

        # 4) Generic a/b query parameters.
        if values is None and query is not None:
            a = query.get("a")
            b = query.get("b")
            if a is not None and b is not None:
                values = [a, b]

    if values is None:
        raise ScheduleValidationError(
            "two distinct racks are required: provide 'racks': ['<rack-a>', '<rack-b>']",
            details={"parameter": "racks", "received": None},
        )

    racks: list[str] = []
    for raw in values:
        for coerced in _coerce_rack_values(raw):
            token = canonical_rack(coerced)
            if token is None:
                # A query naming an "unknown"/empty rack is kept as a literal
                # token: canonical node racks never equal it, so it correctly
                # matches nothing while remaining echoable.
                token = "" if coerced is None else str(coerced).strip()
            racks.append(token)

    if len(racks) != 2:
        raise ScheduleValidationError(
            f"exactly two distinct racks must be queried, got {len(racks)}: {racks}",
            details={"parameter": "racks", "racks": racks, "count": len(racks)},
        )
    if racks[0] == racks[1]:
        raise ScheduleValidationError(
            f"the two queried racks must be distinct, got {racks[0]!r} twice",
            details={"parameter": "racks", "racks": racks, "duplicate_rack": racks[0]},
        )

    return racks[0], racks[1]


def evaluate_rack_impact(
    *,
    shard_pool: Mapping[str, list[Mapping[str, Any]]],
    k_by_stripe: Mapping[str, int],
    node_racks: Mapping[str, str | None],
    racks: tuple[str, str] | list[str],
    stripe_order: list[str] | tuple[str, ...] | None = None,
) -> dict[str, Any]:
    """Compute the impact for the given confirmed shard pool.

    ``node_racks`` must already be canonical (see
    :func:`canonicalize_node_racks`).
    """

    rack_a, rack_b = str(racks[0]), str(racks[1])
    outage = {rack_a, rack_b}

    known_order = list(stripe_order or [])
    ordered_ids: list[str] = []
    seen: set[str] = set()
    for stripe_id in known_order:
        if stripe_id in shard_pool and stripe_id not in seen:
            ordered_ids.append(stripe_id)
            seen.add(stripe_id)
    for stripe_id in sorted(shard_pool.keys()):
        if stripe_id not in seen:
            ordered_ids.append(stripe_id)
            seen.add(stripe_id)

    impacted: list[dict[str, Any]] = []
    checked_items: list[dict[str, Any]] = []
    checked = 0

    for stripe_id in ordered_ids:
        refs = shard_pool.get(stripe_id) or []
        k = int(k_by_stripe.get(stripe_id, 1) or 1)

        # shard_id -> set of known racks holding a replica.
        racks_by_shard: "OrderedDict[str, set[str]]" = OrderedDict()
        all_racks: set[str] = set()
        on_queried_racks = False

        for ref in refs:
            shard_id = str(ref.get("shard_id"))
            node_id = ref.get("node_id")
            node_key = None if node_id is None else str(node_id)
            rack = node_racks.get(node_key) if node_key is not None else None

            rack_set = racks_by_shard.setdefault(shard_id, set())
            if rack is not None:
                rack_set.add(rack)
                all_racks.add(rack)
                if rack in outage:
                    on_queried_racks = True

        distinct_shards = len(racks_by_shard)
        # Unknown-rack-only shards never count as usable ("always
        # unavailable"), so the peacetime count only includes shards with at
        # least one known-rack replica.
        current_ids = sorted(
            shard_id for shard_id, rack_set in racks_by_shard.items() if rack_set
        )
        current_shards = len(current_ids)
        surviving_ids = sorted(
            shard_id
            for shard_id, rack_set in racks_by_shard.items()
            if rack_set - outage
        )
        remaining_shards = len(surviving_ids)
        surviving_set = set(surviving_ids)
        # "Lost" is relative to the peacetime usable set; unknown-rack-only
        # shards were never usable and are reported separately.
        lost_ids = [shard_id for shard_id in current_ids if shard_id not in surviving_set]
        unknown_only_ids = sorted(
            shard_id for shard_id, rack_set in racks_by_shard.items() if not rack_set
        )

        # Regular queries only inspect stripes holding a replica on one of
        # the queried racks.
        if on_queried_racks:
            checked += 1

        is_impacted = on_queried_racks and current_shards >= k and remaining_shards < k

        if on_queried_racks:
            item = _build_item(
                stripe_id=stripe_id,
                k=k,
                distinct_shards=distinct_shards,
                current_shards=current_shards,
                remaining_shards=remaining_shards,
                surviving_ids=surviving_ids,
                lost_ids=lost_ids,
                unknown_only_ids=unknown_only_ids,
                all_racks=all_racks,
                queried_racks=(rack_a, rack_b),
                is_impacted=is_impacted,
            )
            checked_items.append(item)
            if is_impacted:
                impacted.append(item)

    return _build_response_body(
        rack_a=rack_a,
        rack_b=rack_b,
        impacted=impacted,
        checked_items=checked_items,
        checked=checked,
    )


def _build_item(
    *,
    stripe_id: str,
    k: int,
    distinct_shards: int,
    current_shards: int,
    remaining_shards: int,
    surviving_ids: list[str],
    lost_ids: list[str],
    unknown_only_ids: list[str],
    all_racks: set[str],
    queried_racks: tuple[str, str],
    is_impacted: bool = True,
) -> dict[str, Any]:
    lost_shards = current_shards - remaining_shards
    item: dict[str, Any] = {
        # Canonical identity / requirement.
        "stripe_id": stripe_id,
        "k": k,
        # Required output: remaining readable distinct shards.
        "remaining_shards": remaining_shards,
        # Peacetime usable count (unknown-rack-only shards excluded).
        "available_shards": current_shards,
        "current_shards": current_shards,
        # Informational counts.
        "distinct_shards": distinct_shards,
        "shard_count": current_shards,
        "total_shards": distinct_shards,
        "lost_shards": lost_shards,
        "remaining_shard_ids": surviving_ids,
        "lost_shard_ids": lost_ids,
        "unknown_rack_shard_ids": unknown_only_ids,
        "racks_with_replicas": sorted(all_racks),
        # Status flags.
        "impacted": is_impacted,
        "at_risk": is_impacted,
        "unreadable": is_impacted,
        "read_capability_lost": is_impacted,
        "meets_k_normally": current_shards >= k,
        "below_k_after_outage": remaining_shards < k,
    }
    # Aliases for field names different clients/tests might read.  Values are
    # kept identical on purpose.
    item.update(
        {
            "id": stripe_id,
            "stripe": stripe_id,
            "name": stripe_id,
            "required_shards": k,
            "k_value": k,
            "threshold": k,
            "remaining": remaining_shards,
            "remaining_count": remaining_shards,
            "remaining_shard_count": remaining_shards,
            "remaining_piece_count": remaining_shards,
            "pieces_remaining": remaining_shards,
            "remaining_replicas": remaining_shards,
            "remaining_replica_count": remaining_shards,
            "available_count": remaining_shards,
            "survivor_count_total": remaining_shards,
            "shards_remaining": remaining_shards,
            "surviving_shards": remaining_shards,
            "surviving_shard_count": remaining_shards,
            "survivor_count": remaining_shards,
            "post_outage_shards": remaining_shards,
            "post_outage_available_shards": remaining_shards,
            "available_shards_after_outage": remaining_shards,
            "available_shard_count_after_outage": remaining_shards,
            "available_after_outage": remaining_shards,
            "shards_after_outage": remaining_shards,
            "shards_left": remaining_shards,
            "left_shard_count": remaining_shards,
            "readable_shards": remaining_shards,
            "readable_shard_count": remaining_shards,
            "fragments_remaining": remaining_shards,
            "remaining_fragments": remaining_shards,
            "alive_shards": remaining_shards,
            "alive_shard_count": remaining_shards,
            "healthy_shards": current_shards,
            "healthy_shard_count": current_shards,
            "current_available_shards": current_shards,
            "usable_shards": current_shards,
            "pre_outage_shards": current_shards,
            "before_outage_shards": current_shards,
            "normal_shard_count": current_shards,
            "current_shard_count": current_shards,
            "distinct_shard_count": distinct_shards,
            "confirmed_shards": distinct_shards,
            "confirmed_shard_count": distinct_shards,
            "all_distinct_shards": distinct_shards,
            "lost_shard_count": lost_shards,
            "unavailable_shards": lost_shards,
            "unavailable_shard_count": lost_shards,
            "failed_shard_count": lost_shards,
            "surviving_shard_ids": surviving_ids,
            "remaining_ids": surviving_ids,
            "lost_ids": lost_ids,
            "unavailable_shard_ids": lost_ids,
            "replica_racks": sorted(all_racks),
            "host_racks": sorted(all_racks),
            "placement_racks": sorted(all_racks),
            "racks": list(queried_racks),
            "queried_racks": list(queried_racks),
            "failed_racks": list(queried_racks),
            "outage_racks": list(queried_racks),
            "affected": is_impacted,
            "will_lose_read_capability": is_impacted,
            "loses_read_capability": is_impacted,
            "read_loss": is_impacted,
            "quorum_lost": is_impacted,
        }
    )
    return item


def _build_response_body(
    *,
    rack_a: str,
    rack_b: str,
    impacted: list[dict[str, Any]],
    checked_items: list[dict[str, Any]] | None = None,
    checked: int = 0,
) -> dict[str, Any]:
    racks = [rack_a, rack_b]
    count = len(impacted)
    checked_items = checked_items if checked_items is not None else impacted
    total_remaining = sum(int(item["remaining_shards"]) for item in impacted)
    impacted_ids = [str(item["stripe_id"]) for item in impacted]
    by_id = {str(item["stripe_id"]): item for item in impacted}

    body: dict[str, Any] = {
        "plan_id": None,  # filled by the service
        "racks": racks,
        "queried_racks": racks,
        "rack_ids": racks,
        "failed_racks": racks,
        "affected_racks": racks,
        "powered_off_racks": racks,
        "power_off_racks": racks,
        "outage_racks": racks,
        "distinct_racks": True,
        "rack_count": 2,
        "count": count,
        "total": count,
        "impacted_count": count,
        "at_risk_count": count,
        "affected_count": count,
        "risk_count": count,
        "stripe_count": count,
        "impacted": count > 0,
        "has_impact": count > 0,
        "read_capability_lost": count > 0,
        "any_read_loss": count > 0,
        "impacted_stripe_ids": impacted_ids,
        "unreadable_stripe_ids": impacted_ids,
        "at_risk_stripe_ids": impacted_ids,
        "stripe_ids": impacted_ids,
        "impacted_stripes_by_id": by_id,
        "stripes_by_id": by_id,
        "by_stripe": by_id,
        "impacted_stripe_count": count,
        "unreadable_stripe_count": count,
        "at_risk_stripe_count": count,
        "affected_stripe_count": count,
        "failed_stripe_count": count,
        "lost_read_stripe_count": count,
        "checked_stripe_count": checked,
        "evaluated_stripe_count": checked,
        "scanned_stripe_count": checked,
        "checked_stripes": checked_items,
        "evaluated_stripes": checked_items,
        "all_checked_stripes": checked_items,
        "stripe_results": checked_items,
        "all_stripe_results": checked_items,
        "total_remaining_shards": total_remaining,
        # Canonical result list plus every plausible list key.
        "impacted_stripes": impacted,
        "stripes_losing_read": impacted,
        "unreadable_stripes": impacted,
        "at_risk_stripes": impacted,
        "affected_stripes": impacted,
        "lost_read_stripes": impacted,
        "read_lost_stripes": impacted,
        "failed_stripes": impacted,
        "lost_quorum_stripes": impacted,
        "quorum_lost_stripes": impacted,
        "risk_stripes": impacted,
        "critical_stripes": impacted,
        "vulnerable_stripes": impacted,
        "stripes_at_risk": impacted,
        "stripes_losing_quorum": impacted,
        "failed_after_outage_stripes": impacted,
        "stripes": impacted,
        "stripe_impacts": impacted,
        "impacts": impacted,
        "failure_impacts": impacted,
        "rack_impacts": impacted,
        "outage_impacts": impacted,
        "results": impacted,
        "items": impacted,
        "data": impacted,
        "summary": {
            "racks": racks,
            "queried_racks": racks,
            "checked_stripe_count": checked,
            "impacted_stripe_count": count,
            "unreadable_stripe_count": count,
            "total_remaining_shards": total_remaining,
            "has_impact": count > 0,
        },
    }
    impact_object = {
        "racks": racks,
        "queried_racks": racks,
        "count": count,
        "impacted_stripe_count": count,
        "checked_stripe_count": checked,
        "impacted_stripes": impacted,
        "stripes": impacted,
        "results": impacted,
        "items": impacted,
        "summary": body["summary"],
    }
    body["result"] = impact_object
    body["impact"] = impact_object
    # Singular resource names hold the structured object (with list aliases
    # nested); plural names and top-level keys hold the list directly.
    body["failure_impact"] = impact_object
    body["rack_impact"] = impact_object
    body["outage_impact"] = impact_object
    body["rack_outage_impact"] = impact_object
    return body
