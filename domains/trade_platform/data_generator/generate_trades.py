#!/usr/bin/env python3
"""Trade record generator — the test-data backbone for this platform.

Default mode produces a scenario-mix batch exercising every business rule in
../data_contract.yml. Three extra flags support downstream acceptance
tests: --replay-file (cross-batch dedup), --late-for-date (late
arrival/backfill), --conflicting-version (tie-break determinism).
"""

from __future__ import annotations

import argparse
import copy
import json
import random
import sys
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import yaml

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_CONFIG_PATH = SCRIPT_DIR / "config.yaml"
DEFAULT_CONTRACT_PATH = SCRIPT_DIR.parent / "data_contract.yml"


def load_yaml(path: Path) -> dict:
    with open(path) as f:
        return yaml.safe_load(f)


# ---------------------------------------------------------------------------
# Contract-based structural validation (shape only — business-rule
# violations like notional<=0 or an unknown currency are deliberately NOT
# checked here; invalid_custom scenario records are expected to violate
# those, and enforcing them downstream is RAW ingestion's/dbt's job).
# ---------------------------------------------------------------------------


def _is_iso_date(v: str) -> bool:
    try:
        date.fromisoformat(v)
        return True
    except ValueError:
        return False


def _is_iso_timestamp(v: str) -> bool:
    try:
        datetime.fromisoformat(v.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


_TYPE_CHECKERS = {
    "string": lambda v: isinstance(v, str),
    "integer": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "decimal": lambda v: isinstance(v, (int, float)) and not isinstance(v, bool),
    "date": lambda v: isinstance(v, str) and _is_iso_date(v),
    "timestamp": lambda v: isinstance(v, str) and _is_iso_timestamp(v),
}


def validate_record(record: dict, contract: dict) -> list[str]:
    errors = []
    fields_by_name = {f["name"]: f for f in contract["fields"]}

    for name, spec in fields_by_name.items():
        if name not in record:
            errors.append(f"missing field: {name}")
            continue
        value = record[name]
        if value is None:
            if not spec.get("nullable", False):
                errors.append(f"{name}: null not allowed")
            continue
        checker = _TYPE_CHECKERS.get(spec["type"])
        if checker and not checker(value):
            errors.append(f"{name}: expected type {spec['type']}, got {value!r}")
        if "enum" in spec and value not in spec["enum"]:
            errors.append(f"{name}: {value!r} not in {spec['enum']}")
        if spec.get("format") == "iso_4217" and not (
            isinstance(value, str) and len(value) == 3 and value.isalpha()
        ):
            errors.append(f"{name}: not a 3-letter currency code: {value!r}")

    extra = set(record.keys()) - set(fields_by_name.keys())
    if extra:
        errors.append(f"unexpected fields: {sorted(extra)}")

    return errors


# ---------------------------------------------------------------------------
# Generator state — persisted so lower_version_reject / same_version_replace
# / higher_version_valid are guaranteed possible, not probabilistic.
# ---------------------------------------------------------------------------


class GeneratorState:
    def __init__(self, path: Path):
        self.path = path
        if path.exists():
            with open(path) as f:
                self.trades: dict = json.load(f)
        else:
            self.trades = {}

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        with open(tmp, "w") as f:
            json.dump(self.trades, f, indent=2, sort_keys=True)
        tmp.replace(self.path)

    def register(self, trade_id: str, version: int, trade_timestamp: str, maturity_date: str) -> None:
        entry = self.trades.setdefault(
            trade_id, {"max_version": version, "trade_timestamp": trade_timestamp, "maturity_date": maturity_date}
        )
        if version >= entry["max_version"]:
            entry["max_version"] = version
            entry["trade_timestamp"] = trade_timestamp
            entry["maturity_date"] = maturity_date

    def trade_ids_with_min_version(self, min_version: int) -> list[str]:
        return [tid for tid, e in self.trades.items() if e["max_version"] >= min_version]

    def any_trade_id(self) -> str | None:
        """A random existing trade_id, not always the same one.

        next(iter(self.trades)) always returns the first-ever-inserted key
        (dicts preserve insertion order) -- using that instead of a random
        choice would make every higher_version_valid/same_version_replace
        call target that single trade_id instead of a representative
        sample of the population, producing a far larger RULE_LOWER_VERSION
        count than the manifest's own higher_version_valid/
        lower_version_reject figures would predict.
        """
        if not self.trades:
            return None
        return random.choice(list(self.trades.keys()))


# ---------------------------------------------------------------------------
# Field generators
# ---------------------------------------------------------------------------


def rand_trade_id() -> str:
    return f"TRD-{uuid.uuid4().hex[:12].upper()}"


def rand_notional(cfg: dict) -> float:
    lo, hi = cfg["notional_range"]["min"], cfg["notional_range"]["max"]
    return round(random.uniform(lo, hi), 2)


def rand_price(cfg: dict) -> float:
    lo, hi = cfg["price_range"]["min"], cfg["price_range"]["max"]
    return round(random.uniform(lo, hi), 4)


def rand_counterparty(cfg: dict) -> str:
    return random.choice(cfg["counterparty_pool"])


def rand_instrument(cfg: dict) -> str:
    return random.choice(cfg["instrument_types"])


def rand_currency(cfg: dict) -> str:
    return random.choice(cfg["valid_currencies"])


def rand_maturity_date(cfg: dict, trade_date: date) -> date:
    lo, hi = cfg["maturity_offset_days_range"]["min"], cfg["maturity_offset_days_range"]["max"]
    return trade_date + timedelta(days=random.randint(lo, hi))


def rand_time_on(day: date) -> datetime:
    return datetime.combine(day, datetime.min.time()) + timedelta(seconds=random.randint(0, 86399))


def iso_ts(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def base_record(
    cfg: dict,
    trade_id: str,
    version: int,
    trade_date: date,
    trade_timestamp: datetime,
    maturity_date: date | None = None,
) -> dict:
    return {
        "trade_id": trade_id,
        "version": version,
        "trade_date": trade_date.isoformat(),
        "maturity_date": (maturity_date or rand_maturity_date(cfg, trade_date)).isoformat(),
        "counterparty": rand_counterparty(cfg),
        "instrument_type": rand_instrument(cfg),
        "notional": rand_notional(cfg),
        "currency": rand_currency(cfg),
        "price": rand_price(cfg),
        "source_system": cfg["source_system"],
        "trade_timestamp": iso_ts(trade_timestamp),
    }


# ---------------------------------------------------------------------------
# Scenario builders — default scenario-mix mode
# ---------------------------------------------------------------------------


def scenario_new_valid(cfg: dict, state: GeneratorState, today: date) -> dict:
    trade_id = rand_trade_id()
    rec = base_record(cfg, trade_id, 1, today, rand_time_on(today))
    state.register(trade_id, 1, rec["trade_timestamp"], rec["maturity_date"])
    return rec


def scenario_higher_version_valid(cfg: dict, state: GeneratorState, today: date) -> dict | None:
    trade_id = state.any_trade_id()
    if trade_id is None:
        return None
    new_version = state.trades[trade_id]["max_version"] + 1
    rec = base_record(cfg, trade_id, new_version, today, rand_time_on(today))
    state.register(trade_id, new_version, rec["trade_timestamp"], rec["maturity_date"])
    return rec


def scenario_same_version_replace(cfg: dict, state: GeneratorState, today: date) -> dict | None:
    trade_id = state.any_trade_id()
    if trade_id is None:
        return None
    entry = state.trades[trade_id]
    version = entry["max_version"]
    # Later trade_timestamp than what's on record, so this replace is the
    # one expected to win under the (v4) trade_timestamp-descending tie-break.
    prior_ts = datetime.fromisoformat(entry["trade_timestamp"].replace("Z", "+00:00"))
    ts = prior_ts + timedelta(minutes=random.randint(1, 120))
    rec = base_record(cfg, trade_id, version, today, ts)
    state.register(trade_id, version, rec["trade_timestamp"], rec["maturity_date"])
    return rec


def scenario_lower_version_reject(cfg: dict, state: GeneratorState, today: date) -> dict | None:
    candidates = state.trade_ids_with_min_version(2)
    if not candidates:
        return None
    trade_id = random.choice(candidates)
    max_version = state.trades[trade_id]["max_version"]
    lower_version = random.randint(1, max_version - 1)
    # Not registered with state: a rejected record must not move max_version.
    return base_record(cfg, trade_id, lower_version, today, rand_time_on(today))


def scenario_matured_reject(cfg: dict, today: date) -> dict:
    trade_id = rand_trade_id()
    matured_on = today - timedelta(days=random.randint(1, 365))
    return base_record(cfg, trade_id, 1, today, rand_time_on(today), maturity_date=matured_on)


def scenario_invalid_custom(cfg: dict, today: date, subcase: str, batch: list[dict]) -> dict:
    trade_id = rand_trade_id()
    rec = base_record(cfg, trade_id, 1, today, rand_time_on(today))

    if subcase == "notional_non_positive":
        rec["notional"] = -rand_notional(cfg)
    elif subcase == "bad_currency":
        rec["currency"] = random.choice(cfg["invalid_currency_pool"])
    elif subcase == "null_counterparty":
        rec["counterparty"] = None
    elif subcase == "intra_batch_duplicate":
        if batch:
            return copy.deepcopy(random.choice(batch))
        rec["notional"] = -rand_notional(cfg)  # no earlier record yet; fall back to another violation
    return rec


# ---------------------------------------------------------------------------
# Count allocation (largest-remainder method — exact totals, no rounding gaps)
# ---------------------------------------------------------------------------


def compute_counts(weights: dict, total: int) -> dict:
    keys = list(weights.keys())
    wsum = sum(weights.values())
    raw = {k: weights[k] / wsum * total for k in keys}
    counts = {k: int(raw[k]) for k in keys}
    remainder = total - sum(counts.values())
    order = sorted(keys, key=lambda k: raw[k] - counts[k], reverse=True)
    for i in range(remainder):
        counts[order[i % len(order)]] += 1
    return counts


# ---------------------------------------------------------------------------
# Output helpers
# ---------------------------------------------------------------------------


def new_batch_id() -> str:
    return f"batch_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f')}"


def resolve_output_dir(args: argparse.Namespace, cfg: dict) -> Path:
    if args.output_dir:
        return Path(args.output_dir)
    return SCRIPT_DIR / cfg["output_dir"]


def write_batch(out_dir: Path, records: list[dict], breakdown: dict, mode: str, extra: dict | None = None) -> tuple[Path, Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    batch_id = new_batch_id()
    file_name = f"{batch_id}.jsonl"
    batch_path = out_dir / file_name
    with open(batch_path, "w") as f:
        for rec in records:
            f.write(json.dumps(rec, sort_keys=True))
            f.write("\n")

    manifest = {
        "batch_id": batch_id,
        "file_name": file_name,
        "generated_at": iso_ts(datetime.now(timezone.utc)),
        "mode": mode,
        "record_count": len(records),
        "scenario_breakdown": breakdown,
    }
    if extra:
        manifest.update(extra)
    manifest_path = out_dir / f"{batch_id}.manifest.json"
    with open(manifest_path, "w") as f:
        json.dump(manifest, f, indent=2, sort_keys=True)

    return batch_path, manifest_path


def validate_or_die(records: list[dict], contract: dict) -> None:
    problems = []
    for i, rec in enumerate(records):
        for err in validate_record(rec, contract):
            problems.append(f"record[{i}] ({rec.get('trade_id')}, v{rec.get('version')}): {err}")
    if problems:
        print("Contract validation FAILED:", file=sys.stderr)
        for p in problems[:50]:
            print(f"  - {p}", file=sys.stderr)
        if len(problems) > 50:
            print(f"  ... and {len(problems) - 50} more", file=sys.stderr)
        sys.exit(1)


# ---------------------------------------------------------------------------
# Modes
# ---------------------------------------------------------------------------


def mode_default(args: argparse.Namespace, cfg: dict, contract: dict, out_dir: Path, state_path: Path) -> None:
    count = args.count or cfg["default_batch_size"]
    counts = compute_counts(cfg["scenario_mix"], count)
    state = GeneratorState(state_path)
    today = date.today()
    batch: list[dict] = []
    breakdown: dict = {}

    def emit(key: str, rec: dict | None) -> None:
        if rec is None:
            # Bootstrap edge case (e.g. empty state on a fresh run with a
            # skewed mix): fall back to a fresh new_valid so total == count.
            key, rec = "new_valid", scenario_new_valid(cfg, state, today)
        batch.append(rec)
        breakdown[key] = breakdown.get(key, 0) + 1

    for _ in range(counts["new_valid"]):
        emit("new_valid", scenario_new_valid(cfg, state, today))
    for _ in range(counts["higher_version_valid"]):
        emit("higher_version_valid", scenario_higher_version_valid(cfg, state, today))
    for _ in range(counts["lower_version_reject"]):
        emit("lower_version_reject", scenario_lower_version_reject(cfg, state, today))
    for _ in range(counts["same_version_replace"]):
        emit("same_version_replace", scenario_same_version_replace(cfg, state, today))
    for _ in range(counts["matured_reject"]):
        breakdown["matured_reject"] = breakdown.get("matured_reject", 0) + 1
        batch.append(scenario_matured_reject(cfg, today))

    subcase_weights = {k: 1 for k in cfg["invalid_custom_subcases"]}
    subcounts = compute_counts(subcase_weights, counts["invalid_custom"])
    for subcase, n in subcounts.items():
        for _ in range(n):
            breakdown["invalid_custom"] = breakdown.get("invalid_custom", 0) + 1
            batch.append(scenario_invalid_custom(cfg, today, subcase, batch))

    validate_or_die(batch, contract)
    state.save()

    batch_path, manifest_path = write_batch(out_dir, batch, breakdown, mode="default")
    print(f"Wrote {len(batch)} records -> {batch_path}")
    print(f"Manifest -> {manifest_path}")
    print(json.dumps(breakdown, indent=2, sort_keys=True))


def mode_replay(args: argparse.Namespace, out_dir: Path) -> None:
    src = Path(args.replay_file)
    content = src.read_bytes()
    record_count = sum(1 for line in content.splitlines() if line.strip())

    out_dir.mkdir(parents=True, exist_ok=True)
    batch_id = new_batch_id()
    file_name = f"{batch_id}.jsonl"
    dest = out_dir / file_name
    dest.write_bytes(content)  # byte-for-byte: same content, different file

    manifest = {
        "batch_id": batch_id,
        "file_name": file_name,
        "generated_at": iso_ts(datetime.now(timezone.utc)),
        "mode": "replay",
        "replayed_from": str(src),
        "record_count": record_count,
        "scenario_breakdown": {"replay": record_count},
    }
    manifest_path = out_dir / f"{batch_id}.manifest.json"
    with open(manifest_path, "w") as f:
        json.dump(manifest, f, indent=2, sort_keys=True)

    print(f"Replayed {src} -> {dest} ({record_count} records, same content, new file_name/batch_id)")


def mode_late(args: argparse.Namespace, cfg: dict, contract: dict, out_dir: Path, state_path: Path) -> None:
    trade_date = date.fromisoformat(args.late_for_date)
    today = date.today()
    if trade_date >= today:
        print("--late-for-date must be a date in the past relative to today", file=sys.stderr)
        sys.exit(1)
    window = contract.get("late_arrival_window_days")
    if window is not None and (today - trade_date).days > window:
        print(
            f"warning: trade_date is {(today - trade_date).days} days in the past, "
            f"outside late_arrival_window_days={window}",
            file=sys.stderr,
        )

    count = args.count or 10
    state = GeneratorState(state_path)
    batch = []
    for _ in range(count):
        trade_id = rand_trade_id()
        rec = base_record(cfg, trade_id, 1, trade_date, rand_time_on(trade_date))
        state.register(trade_id, 1, rec["trade_timestamp"], rec["maturity_date"])
        batch.append(rec)

    validate_or_die(batch, contract)
    state.save()

    batch_path, manifest_path = write_batch(
        out_dir, batch, {"late_arrival": count}, mode="late_arrival", extra={"trade_date": trade_date.isoformat()}
    )
    print(f"Wrote {len(batch)} late-arriving records (trade_date={trade_date}) -> {batch_path}")
    print(f"Manifest -> {manifest_path}")


def mode_conflicting(args: argparse.Namespace, cfg: dict, contract: dict, out_dir: Path) -> None:
    if args.version is None:
        print("--conflicting-version requires --version", file=sys.stderr)
        sys.exit(1)
    count = args.count or 2
    if count < 2:
        print("--conflicting-version requires --count >= 2", file=sys.stderr)
        sys.exit(1)

    trade_id = args.conflicting_version
    today = date.today()
    priority = contract["source_system_priority"]

    offsets = random.sample(range(0, 86400), count)  # distinct second-offsets -> distinct trade_timestamps
    batch = []
    for i in range(count):
        ts = rand_time_on(today).replace(
            hour=0, minute=0, second=0, microsecond=0
        ) + timedelta(seconds=offsets[i])
        rec = base_record(cfg, trade_id, args.version, today, ts)
        rec["source_system"] = priority[i % len(priority)]
        batch.append(rec)
    random.shuffle(batch)  # randomized emission order across repeated runs

    validate_or_die(batch, contract)

    batch_path, manifest_path = write_batch(
        out_dir,
        batch,
        {"conflicting_version": count},
        mode="conflicting_version",
        extra={"trade_id": trade_id, "version": args.version},
    )
    print(f"Wrote {count} conflicting-version records for {trade_id} v{args.version} -> {batch_path}")
    print(f"Manifest -> {manifest_path}")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=None, help="Batch size (default mode) or record count (other modes).")
    parser.add_argument("--output-dir", default=None, help="Defaults to config.yaml's output_dir.")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH))
    parser.add_argument("--contract", default=str(DEFAULT_CONTRACT_PATH))
    parser.add_argument("--seed", type=int, default=None, help="Seed the RNG for reproducible default-mode output.")

    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--replay-file", default=None, help="Re-emit a prior .jsonl file byte-for-byte under a new filename.")
    mode.add_argument("--late-for-date", default=None, help="ISO date; generate --count records dated in the past.")
    mode.add_argument("--conflicting-version", default=None, help="trade_id; emit --count (>=2) same-version conflicting records.")

    parser.add_argument("--version", type=int, default=None, help="Required with --conflicting-version.")
    return parser


def main() -> None:
    args = build_parser().parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    cfg = load_yaml(Path(args.config))
    contract = load_yaml(Path(args.contract))
    out_dir = resolve_output_dir(args, cfg)
    state_path = out_dir / ".generator_state.json"

    if args.replay_file:
        mode_replay(args, out_dir)
    elif args.late_for_date:
        mode_late(args, cfg, contract, out_dir, state_path)
    elif args.conflicting_version:
        mode_conflicting(args, cfg, contract, out_dir)
    else:
        mode_default(args, cfg, contract, out_dir, state_path)


if __name__ == "__main__":
    main()
