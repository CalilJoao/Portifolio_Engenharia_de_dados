"""Gerador determinístico de eventos de e-commerce e de um feed CDC de clientes.

Simula problemas reais de streaming, de propósito:
  * eventos duplicados (reentrega "at-least-once" do produtor);
  * eventos atrasados (chegam num lote posterior com event_ts antigo);
  * eventos tardios demais (além do watermark -> devem ser descartados nas agregações);
  * CDC fora de ordem (UPDATE com sequence_num menor chegando depois) e DELETEs.

    python generator.py --out .data/stream --batches 6
    python generator.py --out /Volumes/workspace/streaming/landing --batches 2   # no Databricks
"""

from __future__ import annotations

import argparse
import json
import random
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

STATES = ["SP", "RJ", "MG", "RS", "PR", "SC", "BA", "PE", "CE", "GO", "DF", "ES", "PA", "AM"]
STATE_WEIGHTS = [40, 13, 12, 6, 5, 4, 4, 3, 3, 2, 2, 2, 2, 2]
PAYMENTS = ["credit_card", "boleto", "voucher", "debit_card", "pix"]
PAYMENT_WEIGHTS = [60, 15, 5, 5, 15]
CATEGORIES = [
    "beleza_saude",
    "relogios_presentes",
    "cama_mesa_banho",
    "esporte_lazer",
    "informatica",
    "moveis",
    "utilidades",
]
FIRST = ["Ana", "Bruno", "Carla", "Diego", "Elisa", "Fábio", "Gabi", "Hugo", "Iara", "João", "Lia", "Marcos"]
LAST = ["Silva", "Souza", "Costa", "Rocha", "Lima", "Alves", "Ribeiro", "Melo"]
TIERS = ["bronze", "prata", "ouro"]

BASE_TIME = datetime(2026, 1, 5, 9, 0, 0)
BATCH_MINUTES = 15


@dataclass
class State:
    next_order: int = 1
    next_event: int = 1
    next_seq: int = 1
    open_orders: dict[str, dict] = field(default_factory=dict)
    customers: dict[str, dict] = field(default_factory=dict)
    deleted: set[str] = field(default_factory=set)
    late_buffer: list[dict] = field(default_factory=list)
    initial: list[dict] = field(default_factory=list)


def _event(st: State, order: dict, etype: str, ts: datetime, rng: random.Random) -> dict:
    ev = {
        "event_id": f"ev-{st.next_event:07d}",
        "order_id": order["order_id"],
        "customer_id": order["customer_id"],
        "event_type": etype,
        "event_ts": ts.isoformat(timespec="seconds"),
        "amount": order["amount"],
        "state": order["state"],
        "category": order["category"],
        "payment_type": order["payment_type"],
    }
    st.next_event += 1
    return ev


def _insert_customer(st: State, rng: random.Random, ts: datetime) -> dict:
    cid = f"cli-{len(st.customers) + 1:05d}"
    rec = {
        "customer_id": cid,
        "name": f"{rng.choice(FIRST)} {rng.choice(LAST)}",
        "email": f"{cid}@exemplo.com.br",
        "state": rng.choices(STATES, STATE_WEIGHTS)[0],
        "tier": "bronze",
    }
    st.customers[cid] = rec
    change = {
        **rec,
        "operation": "INSERT",
        "sequence_num": st.next_seq,
        "op_ts": ts.isoformat(timespec="seconds"),
    }
    st.next_seq += 1
    return change


def _customer_change(st: State, rng: random.Random, ts: datetime) -> dict:
    """Escolhe INSERT, UPDATE ou DELETE com pesos realistas."""
    active = [c for c in st.customers if c not in st.deleted]
    roll = rng.random()
    if not active or roll < 0.45:
        return _insert_customer(st, rng, ts)
    cid = rng.choice(active)
    rec = dict(st.customers[cid])
    if roll < 0.95:
        if rng.random() < 0.5:
            rec["state"] = rng.choices(STATES, STATE_WEIGHTS)[0]
        else:
            rec["tier"] = TIERS[min(TIERS.index(rec["tier"]) + 1, 2)]
        op = "UPDATE"
    else:
        op = "DELETE"
        st.deleted.add(cid)
    st.customers[cid] = rec
    change = {**rec, "operation": op, "sequence_num": st.next_seq, "op_ts": ts.isoformat(timespec="seconds")}
    st.next_seq += 1
    return change


def generate_batch(
    st: State, batch: int, rng: random.Random, orders_per_batch: int = 60
) -> tuple[list[dict], list[dict]]:
    start = BASE_TIME + timedelta(minutes=batch * BATCH_MINUTES)
    events: list[dict] = []
    # eventos atrasados guardados no lote anterior chegam agora (com event_ts antigo)
    events += st.late_buffer
    st.late_buffer = []

    for _ in range(orders_per_batch):
        ts = start + timedelta(seconds=rng.randint(0, BATCH_MINUTES * 60 - 1))
        known = [c for c in st.customers if c not in st.deleted]
        order = {
            "order_id": f"ped-{st.next_order:06d}",
            "customer_id": rng.choice(known) if known else "cli-anon",
            "amount": round(rng.lognormvariate(4.6, 0.7), 2),
            "state": rng.choices(STATES, STATE_WEIGHTS)[0],
            "category": rng.choice(CATEGORIES),
            "payment_type": rng.choices(PAYMENTS, PAYMENT_WEIGHTS)[0],
            "stage": 0,
        }
        st.next_order += 1
        st.open_orders[order["order_id"]] = order
        events.append(_event(st, order, "created", ts, rng))

    # pedidos abertos avançam no funil (ou são cancelados)
    for oid in list(st.open_orders):
        order = st.open_orders[oid]
        ts = start + timedelta(seconds=rng.randint(0, BATCH_MINUTES * 60 - 1))
        r = rng.random()
        if order["stage"] == 0 and r < 0.85:
            nxt = "paid" if r < 0.80 else "canceled"
        elif order["stage"] == 1 and r < 0.7:
            nxt = "shipped"
        elif order["stage"] == 2 and r < 0.6:
            nxt = "delivered"
        else:
            continue
        ev = _event(st, order, nxt, ts, rng)
        if rng.random() < 0.04:  # atraso moderado: chega no próximo lote
            st.late_buffer.append(ev)
        else:
            events.append(ev)
        order["stage"] = {"paid": 1, "shipped": 2, "delivered": 3, "canceled": 9}[nxt]
        if order["stage"] in (3, 9):
            del st.open_orders[oid]

    # duplicatas (at-least-once)
    dups = rng.sample(events, k=max(1, len(events) // 25)) if events else []
    events += [dict(e) for e in dups]
    # evento tardio demais: 3 horas no passado (além de qualquer watermark razoável)
    if batch >= 2 and events:
        very_late = dict(rng.choice(events))
        very_late["event_id"] = f"ev-late-{batch:04d}"
        very_late["event_ts"] = (start - timedelta(hours=3)).isoformat(timespec="seconds")
        events.append(very_late)
    rng.shuffle(events)

    changes = [_customer_change(st, rng, start + timedelta(seconds=rng.randint(0, 899))) for _ in range(12)]
    # CDC fora de ordem: troca a posição de dois registros do mesmo lote
    if len(changes) > 3:
        i = rng.randrange(len(changes) - 1)
        changes[i], changes[i + 1] = changes[i + 1], changes[i]
    return events, changes


def replay_state(seed: int, upto_batch: int) -> tuple[State, random.Random]:
    """Recria o estado do gerador de forma determinística até o lote informado."""
    st, rng = State(), random.Random(seed)
    st.initial = [_insert_customer(st, rng, BASE_TIME) for _ in range(5)]  # carga inicial
    for b in range(upto_batch):
        generate_batch(st, b, rng)
    return st, rng


def next_batch_number(out: Path) -> int:
    pattern = re.compile(r"batch_(\d{5})\.json$")
    found = [int(m.group(1)) for p in (out / "order_events").glob("*.json") if (m := pattern.search(p.name))]
    return max(found) + 1 if found else 0


def write_batches(out: Path, batches: int, seed: int = 42) -> list[int]:
    start = next_batch_number(out)
    st, rng = replay_state(seed, start)
    (out / "order_events").mkdir(parents=True, exist_ok=True)
    (out / "customers_cdc").mkdir(parents=True, exist_ok=True)
    if start == 0:
        initial = st.initial
        (out / "customers_cdc" / "batch_initial.json").write_text(
            "\n".join(json.dumps(c, ensure_ascii=False) for c in initial), encoding="utf-8"
        )
    written = []
    for b in range(start, start + batches):
        events, changes = generate_batch(st, b, rng)
        (out / "order_events" / f"batch_{b:05d}.json").write_text(
            "\n".join(json.dumps(e, ensure_ascii=False) for e in events), encoding="utf-8"
        )
        (out / "customers_cdc" / f"batch_{b:05d}.json").write_text(
            "\n".join(json.dumps(c, ensure_ascii=False) for c in changes), encoding="utf-8"
        )
        written.append(b)
    return written


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--batches", type=int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    written = write_batches(args.out, args.batches, args.seed)
    print(f"Lotes gerados: {written[0]}..{written[-1]} em {args.out}")


if __name__ == "__main__":
    main()
