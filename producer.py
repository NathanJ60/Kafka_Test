#!/usr/bin/env python3
"""
Producer - Simulateur de Ventes
Interface PyQt5 pour envoyer des événements de vente vers Kafka
"""
import sys
import json
import random
from datetime import datetime
from PyQt5.QtWidgets import (QApplication, QMainWindow, QWidget, QVBoxLayout,
                             QPushButton, QTextEdit, QLabel, QComboBox, QSpinBox, QHBoxLayout)
from PyQt5.QtCore import Qt
from confluent_kafka import Producer


KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "sales"

PRODUCTS = [
    {"id": 1, "name": "Laptop", "price": 1200},
    {"id": 2, "name": "Smartphone", "price": 800},
    {"id": 3, "name": "Headphones", "price": 150},
    {"id": 4, "name": "Keyboard", "price": 80},
    {"id": 5, "name": "Mouse", "price": 45},
]


class ProducerApp(QMainWindow):
    def __init__(self):
        super().__init__()
        self.producer = None
        self.init_kafka()
        self.init_ui()

    def init_kafka(self):
        """Initialise la connexion Kafka"""
        try:
            self.producer = Producer({
                'bootstrap.servers': KAFKA_SERVER,
                'client.id': 'producer-app'
            })
            self.kafka_status = "Connecté"
        except Exception as e:
            self.kafka_status = f"Erreur: {str(e)}"

    def init_ui(self):
        """Initialise l'interface"""
        self.setWindowTitle("🛒 Simulateur de Ventes - Producer")
        self.setGeometry(100, 100, 600, 500)

        central_widget = QWidget()
        self.setCentralWidget(central_widget)
        layout = QVBoxLayout()

        # Status Kafka
        status_label = QLabel(f"📡 Kafka Status: {self.kafka_status}")
        status_label.setStyleSheet("font-weight: bold; color: green;")
        layout.addWidget(status_label)

        # Sélection du produit
        product_layout = QHBoxLayout()
        product_layout.addWidget(QLabel("Produit:"))
        self.product_combo = QComboBox()
        for product in PRODUCTS:
            self.product_combo.addItem(f"{product['name']} - ${product['price']}", product)
        product_layout.addWidget(self.product_combo)
        layout.addLayout(product_layout)

        # Quantité
        qty_layout = QHBoxLayout()
        qty_layout.addWidget(QLabel("Quantité:"))
        self.qty_spin = QSpinBox()
        self.qty_spin.setMinimum(1)
        self.qty_spin.setMaximum(10)
        self.qty_spin.setValue(1)
        qty_layout.addWidget(self.qty_spin)
        layout.addLayout(qty_layout)

        # Bouton Vente
        self.btn_sale = QPushButton("💰 SIMULER UNE VENTE")
        self.btn_sale.setStyleSheet("""
            QPushButton {
                background-color: #4CAF50;
                color: white;
                font-size: 16px;
                font-weight: bold;
                padding: 15px;
                border-radius: 5px;
            }
            QPushButton:hover {
                background-color: #45a049;
            }
        """)
        self.btn_sale.clicked.connect(self.send_sale)
        layout.addWidget(self.btn_sale)

        # Log des événements
        layout.addWidget(QLabel("📋 Événements envoyés:"))
        self.log_text = QTextEdit()
        self.log_text.setReadOnly(True)
        self.log_text.setStyleSheet("background-color: #f0f0f0; font-family: monospace;")
        layout.addWidget(self.log_text)

        central_widget.setLayout(layout)

        self.log("✅ Application démarrée")
        self.log(f"📡 Connecté à Kafka: {KAFKA_SERVER}")

    def send_sale(self):
        """Envoie un événement de vente à Kafka"""
        if not self.producer:
            self.log("❌ Pas de connexion Kafka")
            return

        # Récupérer les données
        product = self.product_combo.currentData()
        quantity = self.qty_spin.value()

        # Créer l'événement
        sale_event = {
            "sale_id": random.randint(1000, 9999),
            "timestamp": datetime.now().isoformat(),
            "product_id": product['id'],
            "product_name": product['name'],
            "price": product['price'],
            "quantity": quantity,
            "total": product['price'] * quantity,
            "customer_email": f"client{random.randint(1, 100)}@example.com"
        }

        try:
            # Envoyer à Kafka
            self.producer.produce(
                KAFKA_TOPIC,
                key=str(sale_event['sale_id']),
                value=json.dumps(sale_event)
            )
            self.producer.flush()

            self.log(f"✅ Vente #{sale_event['sale_id']}: {product['name']} x{quantity} = ${sale_event['total']}")
            self.log(f"   → Email: {sale_event['customer_email']}")

        except Exception as e:
            self.log(f"❌ Erreur lors de l'envoi: {str(e)}")

    def log(self, message):
        """Ajoute un message au log"""
        timestamp = datetime.now().strftime("%H:%M:%S")
        self.log_text.append(f"[{timestamp}] {message}")


if __name__ == "__main__":
    app = QApplication(sys.argv)
    window = ProducerApp()
    window.show()
    sys.exit(app.exec_())
