#!/usr/bin/env python3
"""
Analytics Service Consumer
Écoute le topic "sales" et calcule des statistiques en temps réel
"""
import sys
import json
from datetime import datetime
from collections import defaultdict
from PyQt5.QtWidgets import (QApplication, QMainWindow, QWidget, QVBoxLayout,
                             QTextEdit, QLabel, QGridLayout, QFrame, QHBoxLayout)
from PyQt5.QtCore import QThread, pyqtSignal, Qt
from confluent_kafka import Consumer, KafkaException


KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "sales"
CONSUMER_GROUP = "analytics-service"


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
                'auto.offset.reset': 'earliest',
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


class AnalyticsConsumerApp(QMainWindow):
    def __init__(self):
        super().__init__()
        self.consumer_thread = None
        self.total_sales = 0
        self.total_revenue = 0.0
        self.product_stats = defaultdict(lambda: {"count": 0, "revenue": 0})
        self.init_ui()
        self.start_consumer()

    def init_ui(self):
        """Initialise l'interface"""
        self.setWindowTitle("📊 Analytics Service - Consumer")
        self.setGeometry(250, 250, 750, 600)

        central_widget = QWidget()
        self.setCentralWidget(central_widget)
        layout = QVBoxLayout()

        # Header
        header = QLabel("📊 ANALYTICS SERVICE CONSUMER")
        header.setStyleSheet("font-size: 18px; font-weight: bold; color: #9C27B0;")
        layout.addWidget(header)

        # Status
        self.status_label = QLabel("📡 Status: Démarrage...")
        self.status_label.setStyleSheet("font-weight: bold; color: orange;")
        layout.addWidget(self.status_label)

        # Group ID
        group_label = QLabel(f"👥 Consumer Group: {CONSUMER_GROUP}")
        group_label.setStyleSheet("font-size: 12px; color: #666;")
        layout.addWidget(group_label)

        # Statistiques globales
        layout.addWidget(QLabel("📈 Statistiques Globales:"))
        stats_frame = QFrame()
        stats_frame.setStyleSheet("""
            QFrame {
                background-color: #f0f0f0;
                border: 2px solid #9C27B0;
                border-radius: 5px;
                padding: 10px;
            }
        """)
        stats_layout = QGridLayout()

        self.total_sales_label = QLabel("0")
        self.total_sales_label.setStyleSheet("font-size: 32px; font-weight: bold; color: #9C27B0;")
        self.total_sales_label.setAlignment(Qt.AlignCenter)

        self.total_revenue_label = QLabel("$0.00")
        self.total_revenue_label.setStyleSheet("font-size: 32px; font-weight: bold; color: #4CAF50;")
        self.total_revenue_label.setAlignment(Qt.AlignCenter)

        self.avg_sale_label = QLabel("$0.00")
        self.avg_sale_label.setStyleSheet("font-size: 24px; font-weight: bold; color: #FF5722;")
        self.avg_sale_label.setAlignment(Qt.AlignCenter)

        stats_layout.addWidget(QLabel("Nombre de ventes:"), 0, 0)
        stats_layout.addWidget(self.total_sales_label, 1, 0)

        stats_layout.addWidget(QLabel("Revenu total:"), 0, 1)
        stats_layout.addWidget(self.total_revenue_label, 1, 1)

        stats_layout.addWidget(QLabel("Panier moyen:"), 0, 2)
        stats_layout.addWidget(self.avg_sale_label, 1, 2)

        stats_frame.setLayout(stats_layout)
        layout.addWidget(stats_frame)

        # Top produits
        layout.addWidget(QLabel("🏆 Top Produits:"))
        self.top_products_label = QLabel("Aucune vente encore")
        self.top_products_label.setStyleSheet("""
            background-color: #fff;
            border: 1px solid #ddd;
            padding: 10px;
            font-family: monospace;
            font-size: 12px;
        """)
        self.top_products_label.setMinimumHeight(100)
        layout.addWidget(self.top_products_label)

        # Log
        layout.addWidget(QLabel("📋 Log des événements:"))
        self.log_text = QTextEdit()
        self.log_text.setReadOnly(True)
        self.log_text.setMaximumHeight(120)
        self.log_text.setStyleSheet("""
            background-color: #f5f5f5;
            font-family: monospace;
            font-size: 11px;
            border: 1px solid #ddd;
            padding: 5px;
        """)
        layout.addWidget(self.log_text)

        central_widget.setLayout(layout)

        self.log("✅ Analytics Service démarré")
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
        """Traiter un événement de vente - Calculer les stats"""
        product_id = sale_data.get('product_id')
        product_name = sale_data.get('product_name', 'Unknown')
        total = sale_data.get('total', 0)
        sale_id = sale_data.get('sale_id', 'N/A')
        quantity = sale_data.get('quantity', 0)

        # Mettre à jour les stats
        self.total_sales += 1
        self.total_revenue += total

        self.product_stats[product_name]['count'] += quantity
        self.product_stats[product_name]['revenue'] += total

        # Mettre à jour l'affichage
        self.total_sales_label.setText(str(self.total_sales))
        self.total_revenue_label.setText(f"${self.total_revenue:.2f}")

        avg_sale = self.total_revenue / self.total_sales if self.total_sales > 0 else 0
        self.avg_sale_label.setText(f"${avg_sale:.2f}")

        # Top produits
        sorted_products = sorted(
            self.product_stats.items(),
            key=lambda x: x[1]['revenue'],
            reverse=True
        )

        top_text = ""
        for idx, (product, stats) in enumerate(sorted_products[:5], 1):
            top_text += f"{idx}. {product}: {stats['count']} unités | ${stats['revenue']:.2f}\n"

        self.top_products_label.setText(top_text if top_text else "Aucune vente encore")

        self.log(f"📊 Vente #{sale_id}: {product_name} x{quantity} = ${total:.2f}")
        self.log(f"   └─ Total ventes: {self.total_sales} | Revenu: ${self.total_revenue:.2f}")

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
    window = AnalyticsConsumerApp()
    window.show()
    sys.exit(app.exec_())
