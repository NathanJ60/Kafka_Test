#!/usr/bin/env python3
"""
Inventory Service Consumer
Écoute le topic "sales" et met à jour le stock des produits
"""
import sys
import json
from datetime import datetime
from PyQt5.QtWidgets import (QApplication, QMainWindow, QWidget, QVBoxLayout,
                             QTextEdit, QLabel, QTableWidget, QTableWidgetItem, QHBoxLayout)
from PyQt5.QtCore import QThread, pyqtSignal, Qt
from confluent_kafka import Consumer, KafkaException


KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "sales"
CONSUMER_GROUP = "inventory-service"

# Stock initial
INITIAL_STOCK = {
    1: {"name": "Laptop", "stock": 50},
    2: {"name": "Smartphone", "stock": 100},
    3: {"name": "Headphones", "stock": 200},
    4: {"name": "Keyboard", "stock": 150},
    5: {"name": "Mouse", "stock": 300},
}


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


class InventoryConsumerApp(QMainWindow):
    def __init__(self):
        super().__init__()
        self.consumer_thread = None
        self.update_count = 0
        self.inventory = INITIAL_STOCK.copy()
        self.init_ui()
        self.start_consumer()

    def init_ui(self):
        """Initialise l'interface"""
        self.setWindowTitle("📦 Inventory Service - Consumer")
        self.setGeometry(200, 200, 700, 550)

        central_widget = QWidget()
        self.setCentralWidget(central_widget)
        layout = QVBoxLayout()

        # Header
        header = QLabel("📦 INVENTORY SERVICE CONSUMER")
        header.setStyleSheet("font-size: 18px; font-weight: bold; color: #FF9800;")
        layout.addWidget(header)

        # Status
        self.status_label = QLabel("📡 Status: Démarrage...")
        self.status_label.setStyleSheet("font-weight: bold; color: orange;")
        layout.addWidget(self.status_label)

        # Stats
        stats_layout = QHBoxLayout()
        self.stats_label = QLabel("📊 Mises à jour: 0")
        self.stats_label.setStyleSheet("font-size: 14px; font-weight: bold;")
        stats_layout.addWidget(self.stats_label)

        self.group_label = QLabel(f"👥 Group ID: {CONSUMER_GROUP}")
        self.group_label.setStyleSheet("font-size: 12px; color: #666;")
        stats_layout.addWidget(self.group_label)
        stats_layout.addStretch()
        layout.addLayout(stats_layout)

        # Tableau du stock
        layout.addWidget(QLabel("📊 Stock actuel:"))
        self.stock_table = QTableWidget()
        self.stock_table.setColumnCount(3)
        self.stock_table.setHorizontalHeaderLabels(["ID", "Produit", "Stock"])
        self.stock_table.setRowCount(len(INITIAL_STOCK))
        self.stock_table.setStyleSheet("""
            QTableWidget {
                border: 1px solid #ddd;
                gridline-color: #ddd;
            }
            QHeaderView::section {
                background-color: #FF9800;
                color: white;
                font-weight: bold;
                padding: 5px;
            }
        """)
        self.update_stock_table()
        layout.addWidget(self.stock_table)

        # Log
        layout.addWidget(QLabel("📋 Log des mises à jour:"))
        self.log_text = QTextEdit()
        self.log_text.setReadOnly(True)
        self.log_text.setMaximumHeight(150)
        self.log_text.setStyleSheet("""
            background-color: #f5f5f5;
            font-family: monospace;
            font-size: 11px;
            border: 1px solid #ddd;
            padding: 5px;
        """)
        layout.addWidget(self.log_text)

        central_widget.setLayout(layout)

        self.log("✅ Inventory Service démarré")
        self.log(f"🔌 Connexion à Kafka: {KAFKA_SERVER}")
        self.log(f"📢 Topic: {KAFKA_TOPIC}")
        self.log(f"👥 Consumer Group: {CONSUMER_GROUP}")

    def update_stock_table(self):
        """Mettre à jour l'affichage du tableau"""
        for row, (product_id, data) in enumerate(self.inventory.items()):
            self.stock_table.setItem(row, 0, QTableWidgetItem(str(product_id)))
            self.stock_table.setItem(row, 1, QTableWidgetItem(data['name']))

            stock_item = QTableWidgetItem(str(data['stock']))
            stock_item.setTextAlignment(Qt.AlignCenter)

            # Colorer en rouge si stock faible
            if data['stock'] < 20:
                stock_item.setBackground(Qt.red)
            elif data['stock'] < 50:
                stock_item.setBackground(Qt.yellow)
            else:
                stock_item.setBackground(Qt.green)

            self.stock_table.setItem(row, 2, stock_item)

    def start_consumer(self):
        """Démarrer le thread Kafka"""
        self.consumer_thread = KafkaConsumerThread()
        self.consumer_thread.message_received.connect(self.handle_sale)
        self.consumer_thread.status_changed.connect(self.update_status)
        self.consumer_thread.start()

    def handle_sale(self, sale_data):
        """Traiter un événement de vente - Mettre à jour le stock"""
        self.update_count += 1
        self.stats_label.setText(f"📊 Mises à jour: {self.update_count}")

        product_id = sale_data.get('product_id')
        quantity = sale_data.get('quantity', 0)
        sale_id = sale_data.get('sale_id', 'N/A')
        product_name = sale_data.get('product_name', 'N/A')

        if product_id in self.inventory:
            old_stock = self.inventory[product_id]['stock']
            new_stock = old_stock - quantity
            self.inventory[product_id]['stock'] = new_stock

            self.log(f"📦 Vente #{sale_id}: {product_name} x {quantity}")
            self.log(f"   └─ Stock: {old_stock} → {new_stock}")

            # Alerte stock faible
            if new_stock < 20:
                self.log(f"   ⚠️  ALERTE: Stock faible pour {product_name} ({new_stock} restants)")

            self.update_stock_table()
        else:
            self.log(f"⚠️  Produit ID {product_id} inconnu")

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
    window = InventoryConsumerApp()
    window.show()
    sys.exit(app.exec_())
