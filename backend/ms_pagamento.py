########################################################
# PURPOSE: This application is reponsible for          #
#          generating payment requests by API,         #
#          verifying the status, and confirming the    #
#          payment.                                    #
########################################################

import requests
from flask import Flask, request, jsonify
import pika as rabbit
import threading
import json

app = Flask(__name__)

# STATUS HTTP
OK           = 200
BAD_REQUEST  = 400

############################ FLASK ############################

@app.route('/webhook-status', methods=['POST'])
def webhook_status():
    package = request.get_json()
    
    if not all(k in package for k in ['ID_transacao', 'status', 'ID_leilao', 'ID_usuario']):
        print("Webhook: Dados incompletos.")
        return jsonify({"error": "Dados incompletos no webhook"}), BAD_REQUEST
    
    print(f"🔔 Webhook Recebido: Pagamento {package['status'].upper()} para leilão {package['ID_leilao']}")

    publicar_status_pagamento(package)
    
    return jsonify({"status": "OK", "message": "Status recebido e publicado"}), OK


############################ RabbitMQ ############################
# CALLBACKS

def callback_leilao_vencedor(ch, method, properties, body: bytes):
    package = json.loads(body.decode("UTF-8"))
    
    print(f"💰 Vencedor detectado para Leilão {package['ID_leilao']}. Iniciando pagamento...")

    pagamento_data = {
        'ID_leilao': package['ID_leilao'],
        'ID_usuario': package['ID_usuario'],
        'valor': package['lance'],
        'moeda': 'BRL'
    }

    try:
        response = requests.post("http://localhost:5004/iniciar-transacao", json=pagamento_data)
        response.raise_for_status()
        
        resultado_externo = response.json()
        
        link_package = {
            'ID_leilao': package['ID_leilao'],
            'ID_usuario': package['ID_usuario'],
            'link_pagamento': resultado_externo['link_pagamento']
        }
        
        publicar_link_pagamento(link_package)
        print(f"🔗 Link de pagamento publicado: {resultado_externo['link_pagamento']}")
        
    except requests.exceptions.RequestException as e:
        print(f"🚨 Exceção ao chamar Sistema Externo: {e}")
    finally:
        ch.basic_ack(delivery_tag=method.delivery_tag)

# FUNCTIONS

def publicar_link_pagamento(data: dict):
    broker_IP = 'localhost'
    address = rabbit.ConnectionParameters(broker_IP)
    connection = rabbit.BlockingConnection(address)
    channel = connection.channel()

    channel.exchange_declare(exchange='direct_pagamento', exchange_type='direct')

    channel.basic_publish(
        exchange='direct_pagamento',
        routing_key='link_pagamento',
        body=json.dumps(data, sort_keys=True)
    )

    connection.close()

def publicar_status_pagamento(data: dict):
    broker_IP = 'localhost'
    address = rabbit.ConnectionParameters(broker_IP)
    connection = rabbit.BlockingConnection(address)
    channel = connection.channel()

    channel.exchange_declare(exchange='direct_pagamento', exchange_type='direct')

    channel.basic_publish(
        exchange='direct_pagamento',
        routing_key='status_pagamento',
        body=json.dumps(data, sort_keys=True)
    )

    connection.close()

def consumer():
    IP_broker = "localhost"
    address = rabbit.ConnectionParameters(IP_broker)
    connection = rabbit.BlockingConnection(address)
    channel = connection.channel()

    channel.exchange_declare(exchange="fanout_leilao_vencedor", exchange_type="fanout")

    result = channel.queue_declare(queue='', exclusive=True)
    queue_leilao_vencedor = result.method.queue

    channel.queue_bind(queue=queue_leilao_vencedor, exchange="fanout_leilao_vencedor")
    
    print(' [*] MS Pagamento esperando por eventos leilao_vencedor.')

    channel.basic_consume(
        queue=queue_leilao_vencedor,
        on_message_callback=callback_leilao_vencedor,
        auto_ack=False
    )
    
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        channel.stop_consuming()
        connection.close()
    
if __name__ == "__main__":
    threading.Thread(target=consumer, name="consumer", daemon=True).start()
    print("🌐 MS Pagamento rodando na porta 5003 (para receber Webhooks).")
    app.run(port=5003, debug=False)