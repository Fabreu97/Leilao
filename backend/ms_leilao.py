import threading
from flask import Flask, jsonify, request
import pika as rabbit
import datetime
import uuid
import json

# STATUS HTTP
OK           = 200
ACCEPTED     = 202
BAD_REQUEST  = 400

leiloes_ativos = {}
leiloes_inativos = []
lock = threading.Lock()

############################ FLASK ############################

app = Flask(__name__)

@app.route('/criar-leilao', methods=['POST'])
def create_auction():
    package = request.get_json()

    now = datetime.datetime.now()
    start_date = datetime.datetime.strptime(package['data_inicio'], "%d/%m/%Y %H:%M:%S")
    end_date = datetime.datetime.strptime(package['data_fim'], "%d/%m/%Y %H:%M:%S")

    if(now >= end_date):
        return jsonify({"error": "Data de fim eh antes da data atual."}), 400
    if(start_date >= end_date):
        return jsonify({"error": "Data de inicio eh depois da data de fim."}), 400
    
    package['ID'] = str(uuid.uuid4())
    data = json.dumps(package, sort_keys=True)

    if(start_date < now):
        threading.Thread(target=iniciar_leilao, name=package['ID'], daemon=True, args=(data, )).start()
    else:
        waiting_time = (start_date - now).total_seconds()
        threading.Timer(waiting_time, iniciar_leilao, args=(data, )).start()

    waiting_time = (end_date - now).total_seconds()
    threading.Timer(waiting_time, finalizar_leilao, args=(data, )).start()

    return jsonify({"status": "OK"}), 202


@app.route('/leilao', methods=['GET'])
def get_auctions():
    with lock:
        return jsonify(leiloes_ativos), OK


############################ RabbitMQ ############################
# CALLBACKS
def callback_lance_validado(ch, method, properties, body: bytes):
    package = json.loads(body.decode("UTF-8"))
    with lock:
        if package['ID_leilao'] in leiloes_ativos:
             leiloes_ativos[package['ID_leilao']]['lance'] = package['lance']
    ch.basic_ack(delivery_tag=method.delivery_tag)

# FUNCTIONS
def iniciar_leilao(data: str):
    package = json.loads(data)
    broker_IP = 'localhost'
    address = rabbit.ConnectionParameters(broker_IP)
    connection = rabbit.BlockingConnection(address)
    channel = connection.channel()

    channel.exchange_declare(exchange='direct_leilao', exchange_type='direct')

    channel.basic_publish(
        exchange='direct_leilao',
        routing_key='leilao_iniciado',
        body=data
    )
    with lock:
        leiloes_ativos[package['ID']] = package

    connection.close()


def finalizar_leilao(data: str):
    broker_IP = 'localhost'
    address = rabbit.ConnectionParameters(broker_IP)
    connection = rabbit.BlockingConnection(address)
    channel = connection.channel()

    channel.exchange_declare(exchange='direct_leilao', exchange_type='direct')

    channel.basic_publish(
        exchange='direct_leilao',
        routing_key='leilao_finalizado',
        body=data
    )

    package = json.loads(data)

    with lock:
        if package['ID'] in leiloes_ativos:
            leiloes_inativos.append(leiloes_ativos[package['ID']])
            del leiloes_ativos[package['ID']]

    connection.close()


def consumer():
    broker_IP = 'localhost'
    address = rabbit.ConnectionParameters(broker_IP)
    connection = rabbit.BlockingConnection(address)
    channel = connection.channel()

    channel.exchange_declare(exchange='fanout_lance', exchange_type='fanout')

    result = channel.queue_declare(queue='', exclusive=True)
    queue_name = result.method.queue

    channel.queue_bind(exchange='fanout_lance', queue=queue_name)

    channel.basic_consume(
        queue=queue_name,
        on_message_callback=callback_lance_validado,
        auto_ack=False
    )

    channel.start_consuming()

if __name__ == '__main__':
    threading.Thread(target=consumer, name="Consumer_Leilao", daemon=True).start()
    app.run(port=5001)