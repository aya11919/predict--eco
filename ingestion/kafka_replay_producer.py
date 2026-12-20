"""Publie en Kafka un replay des lignes CSV préparées (données Olist réelles).
Le replay est une démonstration de flux, pas de nouvelles commandes réelles.
"""
import argparse, csv, json, os, time
from kafka import KafkaProducer

TOPIC="ecommerce_orders"

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--input",default="data/processed/ecommerce_orders.csv")
    parser.add_argument("--bootstrap",default=os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:9094"))
    parser.add_argument("--delay",type=float,default=0.1)
    parser.add_argument("--limit",type=int,default=100)
    parser.add_argument("--omit-label", action="store_true", help="Simuler une commande sans cible connue")
    args=parser.parse_args()
    producer=KafkaProducer(bootstrap_servers=args.bootstrap,value_serializer=lambda x:json.dumps(x,ensure_ascii=False).encode("utf-8"),acks="all",retries=5)
    sent=0
    with open(args.input,encoding="utf-8-sig",newline="") as f:
        for row in csv.DictReader(f):
            if args.omit_label: row.pop("is_cancelled", None)
            producer.send(TOPIC,row); sent+=1
            if sent%100==0: producer.flush(); print(f"Événements replay envoyés: {sent}")
            if sent>=args.limit: break
            time.sleep(args.delay)
    producer.flush(); producer.close(); print(f"Total replay: {sent}; topic={TOPIC}")
if __name__=="__main__": main()