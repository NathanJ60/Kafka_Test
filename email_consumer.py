#!/usr/bin/env python3
"""
Email Service Consumer
Écoute le topic "sales" et simule l'envoi d'emails de confirmation
"""
import sys
import json
from datetime import datetime
from PyQt5.QtWidgets import (QApplication, QMainWindow, QWidget, QVBoxLayout,
                             QTextEdit, QLabel, QPushButton, QHBoxLayout)
from PyQt5.QtCore import QThread, pyqtSignal
from confluent_kafka import Consumer, KafkaException


KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "sales"
CONSUMER_GROUP = "email-service"


class KafkaConsumerThread(QThread):
    """Thread pour écouter Kafka en arrière-plan"""
    message_received = pyqtSignal(dict)
    status_changed = pyqtSignal(str)

    def __init__(self):
        super().__init__()
        self.running = True
        self.consumer = None

    def run(self):
        """Boucle principale du consumer"""
        try:
            self.consumer = Consumer({
                'bootstrap.servers': KAFKA_SERVER,
                'group.id': CONSUMER_GROUP,
                'auto.offset.reset': 'earliest',  # Lire depuis le début
                'enable.auto.commit': True
            })

            self.consumer.subscribe([KAFKA_TOPIC])
            self.status_changed.emit("Connecté et en écoute...")

            while self.running:
                msg = self.consumer.poll(timeout=1.0)

                if msg is None:
                    continue

                if msg.error():
                    self.status_changed.emit(f"Erreur: {msg.error()}")
                    continue

                # Décoder le message
                try:
                    sale_data = json.loads(msg.value().decode('utf-8'))
                    self.message_received.emit(sale_data)
                except Exception as e:
                    self.status_changed.emit(f"Erreur décodage: {str(e)}")

        except Exception as e:
            self.status_changed.emit(f"Erreur consumer: {str(e)}")
        finally:
            if self.consumer:
                self.consumer.close()

    def stop(self):
        """Arrêter le consumer proprement"""
        self.running = False


class EmailConsumerApp(QMainWindow):
    def __init__(self):
        super().__init__()
        self.consumer_thread = None
        self.email_count = 0
        self.init_ui()
        self.start_consumer()

    def init_ui(self):
        """Initialise l'interface"""
        self.setWindowTitle("📧 Email Service - Consumer")
        self.setGeometry(150, 150, 650, 500)

        central_widget = QWidget()
        self.setCentralWidget(central_widget)
        layout = QVBoxLayout()

        # Header
        header = QLabel("📧 EMAIL SERVICE CONSUMER")
        header.setStyleSheet("font-size: 18px; font-weight: bold; color: #2196F3;")
        layout.addWidget(header)

        # Status
        self.status_label = QLabel("📡 Status: Démarrage...")
        self.status_label.setStyleSheet("font-weight: bold; color: orange;")
        layout.addWidget(self.status_label)

        # Stats
        stats_layout = QHBoxLayout()
        self.stats_label = QLabel("📊 Emails envoyés: 0")
        self.stats_label.setStyleSheet("font-size: 14px; font-weight: bold;")
        stats_layout.addWidget(self.stats_label)

        self.group_label = QLabel(f"👥 Group ID: {CONSUMER_GROUP}")
        self.group_label.setStyleSheet("font-size: 12px; color: #666;")
        stats_layout.addWidget(self.group_label)
        stats_layout.addStretch()
        layout.addLayout(stats_layout)

        # Log des emails
        layout.addWidget(QLabel("📋 Log des emails de confirmation:"))
        self.log_text = QTextEdit()
        self.log_text.setReadOnly(True)
        self.log_text.setStyleSheet("""
            background-color: #f5f5f5;
            font-family: monospace;
            font-size: 11px;
            border: 1px solid #ddd;
            padding: 5px;
        """)
        layout.addWidget(self.log_text)

        central_widget.setLayout(layout)

        self.log("✅ Email Service démarré")
        self.log(f"🔌 Connexion à Kafka: {KAFKA_SERVER}")
        self.log(f"📢 Topic: {KAFKA_TOPIC}")
        self.log(f"👥 Consumer Group: {CONSUMER_GROUP}")

    def start_consumer(self):
        """Démarrer le thread Kafka"""
        self.consumer_thread = KafkaConsumerThread()
        self.consumer_thread.message_received.connect(self.handle_sale)
        self.consumer_thread.status_changed.connect(self.update_status)
        self.consumer_thread.start()

    def handle_sale(self, sale_data):
        """Traiter un événement de vente - Simuler envoi email"""
        self.email_count += 1
        self.stats_label.setText(f"📊 Emails envoyés: {self.email_count}")

        # Simuler l'envoi d'email
        customer_email = sale_data.get('customer_email', 'unknown@example.com')
        sale_id = sale_data.get('sale_id', 'N/A')
        product_name = sale_data.get('product_name', 'N/A')
        quantity = sale_data.get('quantity', 0)
        total = sale_data.get('total', 0)

        self.log("=" * 60)
        self.log(f"📧 EMAIL #{self.email_count} - Vente #{sale_id}")
        self.log(f"   À: {customer_email}")
        self.log(f"   Sujet: Confirmation de commande #{sale_id}")
        self.log(f"   Contenu:")
        self.log(f"   └─ Produit: {product_name} x {quantity}")
        self.log(f"   └─ Total: ${total}")
        self.log(f"   ✅ Email envoyé avec succès (simulé)")

    def update_status(self, status):
        """Mettre à jour le status"""
        self.status_label.setText(f"📡 Status: {status}")
        if "Connecté" in status:
            self.status_label.setStyleSheet("font-weight: bold; color: green;")
        elif "Erreur" in status:
            self.status_label.setStyleSheet("font-weight: bold; color: red;")

    def log(self, message):
        """Ajouter un message au log"""
        timestamp = datetime.now().strftime("%H:%M:%S")
        self.log_text.append(f"[{timestamp}] {message}")

    def closeEvent(self, event):
        """Arrêter proprement le consumer à la fermeture"""
        if self.consumer_thread:
            self.consumer_thread.stop()
            self.consumer_thread.wait()
        event.accept()


if __name__ == "__main__":
    app = QApplication(sys.argv)
    window = EmailConsumerApp()
    window.show()
    sys.exit(app.exec_())
