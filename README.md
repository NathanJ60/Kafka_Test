# Kafka Test Project - Système de Vente en Temps Réel

Projet de démonstration Kafka avec Producer/Consumer utilisant PyQt5.

## Architecture

```
Kafka Server (localhost:9092)
└── Kafka Broker (mode KRaft)
    └── Topic: "sales"

Applications Locales
├── producer.py (Producer)
│   └── Simule des ventes
│
└── 3 Consumers (écoutent tous le même topic)
    ├── email_consumer.py (group: email-service)
    │   └── Simule l'envoi d'emails
    │
    ├── inventory_consumer.py (group: inventory-service)
    │   └── Met à jour le stock
    │
    └── analytics_consumer.py (group: analytics-service)
        └── Calcule les statistiques
```

## Pré-requis

- Python 3.10+
- pip3

## Installation

### 1. Installer les dépendances Python

```bash
pip3 install -r requirements.txt
```

### 2. Installer et lancer Kafka localement

Téléchargez et installez Kafka depuis https://kafka.apache.org/downloads

Démarrez Kafka en mode KRaft :
```bash
cd kafka_2.13-3.9.0

# Générer un cluster ID
KAFKA_CLUSTER_ID=$(bin/kafka-storage.sh random-uuid)

# Formatter le stockage
bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID -c config/kraft/server.properties

# Démarrer Kafka
bin/kafka-server-start.sh config/kraft/server.properties
```

Créer le topic "sales" :
```bash
bin/kafka-topics.sh --create --topic sales --bootstrap-server localhost:9092
```

## Utilisation

### Lancer les applications

**Important** : Lancer les consumers AVANT le producer pour voir tous les événements.

#### 1. Lancer les 3 consumers (dans 3 terminaux séparés)

Terminal 1 - Email Service :
```bash
python3 email_consumer.py
```

Terminal 2 - Inventory Service :
```bash
python3 inventory_consumer.py
```

Terminal 3 - Analytics Service :
```bash
python3 analytics_consumer.py
```

#### 2. Lancer le producer

Terminal 4 - Producer :
```bash
python3 producer.py
```

### Tester le système

1. Dans l'interface du **Producer** :
   - Sélectionnez un produit
   - Choisissez une quantité
   - Cliquez sur "SIMULER UNE VENTE"

2. Observez **en temps réel** les 3 consumers :
   - **Email Consumer** : Affiche l'email de confirmation envoyé
   - **Inventory Consumer** : Met à jour le stock du produit
   - **Analytics Consumer** : Calcule les statistiques (total ventes, revenu, etc.)

## Concepts Kafka Démontrés

### 1. Topic
- **sales** : Canal unique où tous les événements de vente sont publiés

### 2. Producer
- Envoie des messages JSON dans le topic "sales"
- Chaque message = 1 vente

### 3. Consumer Groups
- **email-service** : Lit tous les messages pour envoyer des emails
- **inventory-service** : Lit tous les messages pour gérer le stock
- **analytics-service** : Lit tous les messages pour les statistiques

**Particularité** : Les 3 consumers reçoivent **le même message** en même temps !

### 4. Offset Management
- Kafka se souvient où chaque consumer group en est dans la lecture
- Si un consumer crash et redémarre, il reprend là où il s'était arrêté

## Structure du Projet

```
Kafka_Test/
├── README.md
├── requirements.txt
├── producer.py              # Interface de simulation de ventes
├── email_consumer.py        # Consumer - Service email
├── inventory_consumer.py    # Consumer - Service inventaire
└── analytics_consumer.py    # Consumer - Service analytics
```

## Données Échangées

Format JSON d'un événement de vente :
```json
{
  "sale_id": 1234,
  "timestamp": "2025-11-11T20:30:00",
  "product_id": 1,
  "product_name": "Laptop",
  "price": 1200,
  "quantity": 2,
  "total": 2400,
  "customer_email": "client42@example.com"
}
```

## Troubleshooting

### Les consumers ne reçoivent rien
- Vérifier que Kafka tourne sur le serveur : `ps aux | grep kafka`
- Vérifier la connexion réseau au serveur

### Erreur "No module named 'confluent_kafka'"
```bash
pip3 install confluent-kafka
```

### Erreur "No module named 'PyQt5'"
```bash
pip3 install PyQt5
```

### Voir les logs Kafka
```bash
tail -f kafka_2.13-3.9.0/logs/server.log
```

### Arrêter Kafka
```bash
cd kafka_2.13-3.9.0
bin/kafka-server-stop.sh
```

## Commandes Kafka Utiles

### Lister les topics
```bash
cd kafka_2.13-3.9.0
bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

### Voir les messages du topic (console consumer)
```bash
cd kafka_2.13-3.9.0
bin/kafka-console-consumer.sh --topic sales --from-beginning --bootstrap-server localhost:9092
```

### Voir les consumer groups actifs
```bash
cd kafka_2.13-3.9.0
bin/kafka-consumer-groups.sh --list --bootstrap-server localhost:9092
```

### Voir l'offset d'un consumer group
```bash
cd kafka_2.13-3.9.0
bin/kafka-consumer-groups.sh --describe --group email-service --bootstrap-server localhost:9092
```

## Pour Aller Plus Loin

- Ajouter plus de partitions au topic pour tester le load balancing
- Lancer plusieurs instances du même consumer group
- Ajouter de l'authentification SSL/TLS
- Utiliser Kafka Streams pour du traitement avancé
- Intégrer avec d'autres systèmes (bases de données, etc.)
