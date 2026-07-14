import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer
import os

KAFKA_SERVER = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:19092')
# 1 configuration  pour se connecter à redpanda
producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# 2 Données aléatoires généré automatiquement
request_types = ['Support Technique', 'Facturation', 'Information', 'Réclamation']
priorities = ['Basse', 'Moyenne', 'Haute', 'Urgente']
requests_desc = [
    "Mon mot de passe ne fonctionne plus.",
    "Je souhaite modifier mes coordonnées bancaires.",
    "Où en est la livraison de ma commande ?",
    "Le produit reçu est défectueux.",
    "Je n'arrive pas à me connecter à l'application."
]

# 3 fonction pour générer  ticket unique
def generate_ticket():
    return {
        "ticket_id": random.randint(10000, 99999),
        "client_id": random.randint(1, 500),
        "created_at": datetime.now().isoformat(),
        "request": random.choice(requests_desc),
        "request_type": random.choice(request_types),
        "priority": random.choice(priorities)
    }

# 4 Boucle d'envoi en temps réel avec pause toutes les 5 secondes
if __name__ == "__main__":
    print("🚀 Début de l'envoi des tickets vers Redpanda...")
    try:
        while True:
            ticket = generate_ticket()
            
            # Envoi du dictionnaire json vers le topic 'client_tickets'
            producer.send('client_tickets', ticket)
            print(f"✅ Ticket envoyé : {ticket}")
            
            # Pause de 2 secondes entre chaque ticket pour voir ce qu'il se passe
            time.sleep(5) 
            
    except KeyboardInterrupt:
        print("\n🛑 Arrêt de la production de tickets.")
    finally:
        producer.close()