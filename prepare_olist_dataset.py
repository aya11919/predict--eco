"""Prépare les commandes Olist au niveau commande, sans modifier les sources."""
import argparse
import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd

PROJECT_DIR = Path(__file__).resolve().parent
OUTPUT_FILE = PROJECT_DIR / "data" / "processed" / "ecommerce_orders.csv"
REQUIRED_FILES = (
    "olist_orders_dataset.csv",
    "olist_customers_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
)
OUTPUT_COLUMNS = [
    "order_id", "customer_id", "order_purchase_timestamp", "is_cancelled",
    "item_count", "items_amount", "freight_amount", "payment_amount",
    "payment_count", "customer_city", "customer_state",
]


def parse_args():
    parser = argparse.ArgumentParser(description="Prépare les CSV Olist sans modifier les sources.")
    parser.add_argument("--data-dir", type=Path,
                        default=Path(os.environ.get("OLIST_DATA_DIR", PROJECT_DIR / "data" / "raw")),
                        help="Dossier des CSV Olist, ou variable OLIST_DATA_DIR.")
    parser.add_argument("--output", type=Path, default=OUTPUT_FILE,
                        help="Nouvelle sortie CSV. Une sortie existante est refusée.")
    return parser.parse_args()


def load_csv_files(data_dir):
    missing = [name for name in REQUIRED_FILES if not (data_dir / name).is_file()]
    if missing:
        raise FileNotFoundError(f"Dossier {data_dir.resolve()} : fichiers manquants : {', '.join(missing)}")
    return {name: pd.read_csv(data_dir / name) for name in REQUIRED_FILES}


def require_columns(frame, columns, name):
    missing = set(columns) - set(frame.columns)
    if missing:
        raise ValueError(f"{name} : colonnes manquantes : {sorted(missing)}")


def unique_records(frame, keys, name):
    # Seuls les doublons entièrement identiques sont retirés.
    before = len(frame)
    frame = frame.drop_duplicates().copy()
    if frame[keys].isna().any().any():
        raise ValueError(f"{name} : clé nulle dans {keys}")
    if frame.duplicated(keys).any():
        raise ValueError(f"{name} : plusieurs lignes différentes pour la clé {keys}")
    print(f"{name} : doublons identiques retirés = {before - len(frame)}")
    return frame


def numeric_columns(frame, columns, name):
    frame = frame.copy()
    for column in columns:
        values = pd.to_numeric(frame[column], errors="coerce")
        if values.isna().any() or not np.isfinite(values).all() or (values < 0).any():
            raise ValueError(f"{name} : valeurs absentes, non numériques ou négatives dans {column}")
        frame[column] = values
    return frame


def aggregate_items(items):
    require_columns(items, ["order_id", "order_item_id", "price", "freight_value"], "Articles")
    items = unique_records(items, ["order_id", "order_item_id"], "Articles")
    items = numeric_columns(items, ["price", "freight_value"], "Articles")
    return items.groupby("order_id", as_index=False).agg(
        item_count=("order_item_id", "size"),
        items_amount=("price", "sum"),
        freight_amount=("freight_value", "sum"),
    )


def aggregate_payments(payments):
    require_columns(payments, ["order_id", "payment_sequential", "payment_value"], "Paiements")
    payments = unique_records(payments, ["order_id", "payment_sequential"], "Paiements")
    payments = numeric_columns(payments, ["payment_value"], "Paiements")
    return payments.groupby("order_id", as_index=False).agg(
        payment_amount=("payment_value", "sum"),
        payment_count=("payment_sequential", "size"),
    )


def prepare_dataset(tables):
    orders = tables["olist_orders_dataset.csv"].copy()
    customers = tables["olist_customers_dataset.csv"].copy()
    require_columns(orders, ["order_id", "order_status", "customer_id", "order_purchase_timestamp"], "Commandes")
    require_columns(customers, ["customer_id", "customer_city", "customer_state"], "Clients")
    orders = unique_records(orders, ["order_id"], "Commandes")
    customers = unique_records(customers, ["customer_id"], "Clients")
    orders = orders[orders["order_status"].isin(["canceled", "delivered"])].copy()
    orders["is_cancelled"] = orders["order_status"].map({"canceled": 1, "delivered": 0}).astype("int8")
    orders["order_purchase_timestamp"] = pd.to_datetime(orders["order_purchase_timestamp"], errors="coerce")
    if orders["order_purchase_timestamp"].isna().any():
        raise ValueError("Horodatage de commande absent ou invalide")
    result = orders[["order_id", "customer_id", "order_purchase_timestamp", "is_cancelled"]]
    # Les agrégats sont calculés séparément pour éviter un produit articles × paiements.
    # Leur usage prédictif suppose qu'ils soient disponibles au checkout.
    result = result.merge(aggregate_items(tables["olist_order_items_dataset.csv"]),
                          on="order_id", how="left", validate="one_to_one")
    result = result.merge(aggregate_payments(tables["olist_order_payments_dataset.csv"]),
                          on="order_id", how="left", validate="one_to_one")
    result = result.merge(customers[["customer_id", "customer_city", "customer_state"]],
                          on="customer_id", how="left", validate="many_to_one")
    # L'absence de lignes associées signifie zéro article ou paiement enregistré.
    for column in ["item_count", "payment_count"]:
        result[column] = result[column].fillna(0).astype("int64")
    for column in ["items_amount", "freight_amount", "payment_amount"]:
        result[column] = result[column].fillna(0.0).astype("float64")
    for column in ["customer_city", "customer_state"]:
        result[column] = result[column].fillna("unknown").astype("string")
    if result["order_id"].duplicated().any():
        raise ValueError("Plusieurs lignes pour un order_id après jointure")
    return result[OUTPUT_COLUMNS].reset_index(drop=True)


def main():
    args = parse_args()
    try:
        if args.output.exists():
            raise FileExistsError(f"Sortie existante, choisir --output avec un nouveau chemin : {args.output}")
        tables = load_csv_files(args.data_dir)
        dataset = prepare_dataset(tables)
        if dataset.empty:
            raise ValueError("Dataset vide")
        args.output.parent.mkdir(parents=True, exist_ok=True)
        # Le mode exclusif protège aussi contre une création concurrente.
        with args.output.open("x", encoding="utf-8", newline="") as output:
            dataset.to_csv(output, index=False)
        checked = pd.read_csv(args.output)
        if len(checked) != len(dataset) or checked["order_id"].isna().any() or checked["order_id"].duplicated().any():
            raise ValueError("Échec de la relecture du CSV")
        print(f"CSV vérifié : {args.output.resolve()} | lignes={len(checked)} | colonnes={len(checked.columns)}")
        print("Colonnes : " + ", ".join(checked.columns))
        print("Manquants :\n" + checked.isna().sum().to_string())
        print("Cible :\n" + checked.is_cancelled.value_counts().sort_index().to_string())
        print(f"Sans article : {(checked.item_count == 0).sum()} | sans paiement : {(checked.payment_count == 0).sum()}")
        return 0
    except Exception as exc:
        print(f"Erreur : {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())