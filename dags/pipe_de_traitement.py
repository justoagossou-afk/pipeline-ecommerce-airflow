'''Contexte : Pipeline de traitement de commandes e-commerce
Tu travailles pour une boutique en ligne. Chaque matin, tu dois :

1-Extraire les nouvelles commandes de la journée
2-Calculer le montant total et appliquer une remise si > 1000€
3-Générer un rapport résumé
4-Envoyer une notification avec le résumé'''

from airflow.sdk import dag, task
from datetime import datetime

@dag(
    dag_id="ecommerce_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["ecommerce", "xcom"]
)
def ecommerce_pipeline():
    
#1-Extraire les nouvelles commandes de la journée
    @task
    def extract_orders():
        """Simule l'extraction des commandes depuis une base de données"""
        commandes = [
            {"id": 1, "client": "Jean Dupont",   "montant": 250.0},
            {"id": 2, "client": "Marie Claire",  "montant": 480.0},
            {"id": 3, "client": "Paul Martin",   "montant": 320.0},
            {"id": 4, "client": "Sophie Durand", "montant": 150.0},
        ]
        print(f"[EXTRACT] {len(commandes)} commandes extraites")
        return commandes
    
#2-Calculer le montant total et appliquer une remise si > 1000€
    @task
    def calcul_total(commandes):
        total = sum(c["montant"] for c in commandes)
        remise = 0.0

        if total > 1000:
            remise = total * 0.10
            print(f"[CALCUL] Total > 1000€ on applique 10% de remise")

        resultat = {
            "nbre_commandes": len(commandes),
            "total_brute":    total,
            "remise":         remise,
            "total_net":      total - remise
        }
        print(f"[CALCUL] Total : {total}, Remise : {remise}, Net : {total - remise}")
        return resultat
    
#3-Générer un rapport résumé
    @task
    def generate_report(resultat):
        rapport = f"""
================================
  RAPPORT DES COMMANDES DU JOUR
================================
Nombre de commandes : {resultat['nbre_commandes']}
Total brut          : {resultat['total_brute']}€
Remise appliquée    : {resultat['remise']}€
Total net           : {resultat['total_net']}€
================================
        """
        print(rapport)
        return rapport
    
#4-Envoyer une notification avec le résumé
    @task
    def send_notification(rapport):
        """Simule l'envoi d'une notification avec le rapport"""
        print("[NOTIFICATION] Envoi du rapport par email...")
        print(f"[NOTIFICATION] Contenu :\n{rapport}")
        print("[NOTIFICATION] Email envoyé avec succès !")

    # ── Définir le flux avec passage de données via XCOM ──
    commandes = extract_orders()
    resultat  = calcul_total(commandes)
    rapport   = generate_report(resultat)
    send_notification(rapport)

ecommerce_pipeline()