# IMPORTS
import pika as rabbit
import json
from flask import Flask, jsonify, request, render_template
from flask_sse import sse
import requests
import os
import threading

# STATUS HTTP
OK           = 200
CREATED      = 201
ACCEPTED     = 202
BAD_REQUEST  = 400
NOT_FOUND    = 404

############################ FLASK ############################

TEMPLATE_FOLDER = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "frontend")

app = Flask(__name__, template_folder=TEMPLATE_FOLDER)
app.config['REDIS_URL'] = "redis://localhost:6379"
app.register_blueprint(sse, url_prefix='/stream')

@app.route("/")
def index():
    return render_template('frontend.html')

@app.route('/leilao', methods=['POST'])
def create_auction():
    package = request.get_json()

    try:
        response = requests.post("http://localhost:5001/criar-leilao", json=package)
    except requests.exceptions.ConnectionError:
        return jsonify({"error": "Erro na conexão do microservico Leilao."}), 404
    except Exception as e:
        print(f"Exception: {type(e).__name__}")
        return jsonify({"error": "Leilao nao criado."}), 400
    return jsonify(response.json()), response.status_code

@app.route('/leiloes', methods=['GET'])
def get_active_auctions():
    try:
        response = requests.get("http://localhost:5001/leilao")
        return jsonify(response.json()), response.status_code
    except requests.exceptions.ConnectionError:
        return jsonify({"error": "Erro na conexão do microservico Leilao."}), 404
    except Exception as e:
        print(f"Exception: {type(e).__name__}")
        return jsonify({"error": "Erro na requisicao do microservico Leilao."}), 404


@app.route('/lance', methods=['POST'])
def create_bid():
    package = request.get_json()
    try:
        response = requests.post("http://localhost:5002/lance", json=package)
        return jsonify(response.json()), response.status_code
    except requests.exceptions.ConnectionError:
        return jsonify({"error": "Erro na conexão do microservico Lance."}), 404
    except Exception as e:
        print(f"Exception: {type(e).__name__}")
        return jsonify({"error": "Erro na requisicao do microservico lance."}), 404

############################ RabbitMQ ############################
# CALLBACKS

def callback_lance_validado(ch, method, properties, body: bytes):
    package = json.loads(body.decode('UTF-8'))
    print(body.decode("UTF-8"))

    with app.app_context():
        sse.publish(package, type='lance_valido', channel=package['ID_leilao'])

    ch.basic_ack(delivery_tag=method.delivery_tag)

def callback_lance_invalidado(ch, method, properties, body: bytes):
    package = json.loads(body.decode('UTF-8'))

    with app.app_context():
        sse.publish(package, type='lance_invalido', channel=package['ID_leilao'])

    ch.basic_ack(delivery_tag=method.delivery_tag)

def callback_leilao_vencedor(ch, method, properties, body: bytes):
    package = json.loads(body.decode('UTF-8'))

    with app.app_context():
        sse.publish(package, type='leilao_vencedor', channel=package['ID_leilao'])

    ch.basic_ack(delivery_tag=method.delivery_tag)

def callback_link_pagamento(ch, method, properties, body: bytes):
    package = json.loads(body.decode('UTF-8'))
    
    id_vencedor = package.get('ID_usuario')

    if id_vencedor:
        with app.app_context():
            sse.publish(package, type='link_pagamento', channel=id_vencedor)
    
    ch.basic_ack(delivery_tag=method.delivery_tag)

def callback_status_pagamento(ch, method, properties, body: bytes):
    package = json.loads(body.decode('UTF-8'))
    
    id_vencedor = package.get('ID_usuario')

    if id_vencedor:
        with app.app_context():
            sse.publish(package, type='status_pagamento', channel=id_vencedor)
    
    ch.basic_ack(delivery_tag=method.delivery_tag)

########################### FUNCTIONS ############################

def consumer():
    broker_IP = 'localhost'
    address = rabbit.ConnectionParameters(broker_IP)
    connection = rabbit.BlockingConnection(address)
    channel = connection.channel()

    # Exchange
    channel.exchange_declare(exchange='direct_lance', exchange_type='direct')
    channel.exchange_declare(exchange='fanout_lance', exchange_type='fanout')
    channel.exchange_declare(exchange='fanout_leilao_vencedor', exchange_type='fanout')
    channel.exchange_declare(exchange='direct_pagamento', exchange_type='direct')

    # Queue
    result_lance_valido = channel.queue_declare(queue='', exclusive=True)
    queue_lance_validado = result_lance_valido.method.queue
    
    result_leilao_vencedor = channel.queue_declare(queue='', exclusive=True)
    queue_leilao_vencedor = result_leilao_vencedor.method.queue
    
    channel.queue_declare(queue='lance_invalidado_gateway', exclusive=False)
    channel.queue_declare(queue='link_pagamento_gateway', exclusive=False)
    channel.queue_declare(queue='status_pagamento_gateway', exclusive=False)

    # Bind
    channel.queue_bind(exchange='fanout_lance', queue=queue_lance_validado)
    channel.queue_bind(exchange='direct_lance', queue='lance_invalidado_gateway', routing_key='lance_invalidado')
    channel.queue_bind(exchange='fanout_leilao_vencedor', queue=queue_leilao_vencedor)
    channel.queue_bind(exchange='direct_pagamento', queue='link_pagamento_gateway', routing_key='link_pagamento')
    channel.queue_bind(exchange='direct_pagamento', queue='status_pagamento_gateway', routing_key='status_pagamento')


    channel.basic_consume(
        queue=queue_lance_validado,
        on_message_callback=callback_lance_validado,
        auto_ack=False
    )

    channel.basic_consume(
        queue='lance_invalidado_gateway',
        on_message_callback=callback_lance_invalidado,
        auto_ack=False
    )

    channel.basic_consume(
        queue='link_pagamento_gateway',
        on_message_callback=callback_link_pagamento,
        auto_ack=False
    )

    channel.basic_consume(
        queue='status_pagamento_gateway',
        on_message_callback=callback_status_pagamento,
        auto_ack=False
    )

    channel.basic_consume(
        queue=queue_leilao_vencedor,
        on_message_callback=callback_leilao_vencedor,
        auto_ack=False
    )

    channel.start_consuming()

if __name__ == '__main__':
    threading.Thread(target=consumer, name='Consumer', daemon=True).start()
    print("🌐 API Gateway rodando na porta 5000.")
    app.run(debug=False, port=5000, host='0.0.0.0')