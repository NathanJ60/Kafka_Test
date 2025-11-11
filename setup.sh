#!/bin/bash

echo "=== Configuration du Projet Kafka ==="
echo ""

# Vérifier si Homebrew est installé
if ! command -v brew &> /dev/null; then
    echo "❌ Homebrew n'est pas installé."
    echo "Installez Homebrew depuis : https://brew.sh"
    exit 1
fi

# Installer librdkafka si nécessaire
if ! brew list librdkafka &> /dev/null; then
    echo "📦 Installation de librdkafka..."
    brew install librdkafka
else
    echo "✅ librdkafka déjà installé"
fi

# Créer l'environnement virtuel
if [ ! -d "venv" ]; then
    echo "📦 Création de l'environnement virtuel..."
    python3 -m venv venv
    echo "✅ Environnement virtuel créé"
else
    echo "✅ Environnement virtuel déjà existant"
fi

# Activer l'environnement virtuel
echo ""
echo "🔧 Activation de l'environnement virtuel..."
source venv/bin/activate

# Installer les dépendances
echo ""
echo "📥 Installation des dépendances Python..."
pip install --upgrade pip

# Installer confluent-kafka avec les bons chemins
echo "Installation de confluent-kafka..."
C_INCLUDE_PATH=/opt/homebrew/include LIBRARY_PATH=/opt/homebrew/lib pip install confluent-kafka==2.6.1

# Installer PyQt5
echo "Installation de PyQt5..."
pip install PyQt5==5.15.11

echo ""
echo "✅ Installation terminée !"
echo ""
echo "================================================"
echo "Pour utiliser le projet :"
echo "1. Activez l'environnement virtuel :"
echo "   source venv/bin/activate"
echo ""
echo "2. Lancez les applications :"
echo "   python3 producer.py"
echo "   python3 email_consumer.py"
echo "   python3 inventory_consumer.py"
echo "   python3 analytics_consumer.py"
echo "================================================"
