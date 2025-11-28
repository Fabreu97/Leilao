########################################################
# PURPOSE: Simulates the External Payment System       #
########################################################

from flask import Flask, request, jsonify
import requests
import threading
import time
import random

app = Flask(__name__)

URL_WEBHOOK_MS_PAGAMENTO = "http://localhost:5003/webhook-status" 
PORTA_PAGAMENTO_EXTERNO = 5004

transacoes = {}

@app.route('/pagamento/<id_transacao>', methods=['GET'])
def pagina_pagamento(id_transacao):
    if id_transacao in transacoes:
        return f"""
            <!DOCTYPE html>
            <html>
            <head><title>Pagar {id_transacao}</title></head>
            <body>
                <h1>Página de Pagamento Simulado</h1>
                <p>Transação: <b>{id_transacao}</b></p>
                <p>Leilão ID: <b>{transacoes[id_transacao]['ID_leilao']}</b></p>
                <p>Valor: R$ <b>{transacoes[id_transacao]['valor']:.2f}</b></p>
                <button onclick="simularPagamento('aprovado')">✅ Aprovar Pagamento</button>
                <button onclick="simularPagamento('recusado')">❌ Recusar Pagamento</button>
                <script>
                    async function simularPagamento(status) {{
                        const payload = {{
                            ID_transacao: '{id_transacao}',
                            status: status,
                            valor: {transacoes[id_transacao]['valor']},
                            ID_leilao: '{transacoes[id_transacao]['ID_leilao']}',
                            ID_usuario: '{transacoes[id_transacao]['ID_usuario']}'
                        }};
                        
                        console.log('Enviando Webhook:', payload);
                        
                        const resp = await fetch('{URL_WEBHOOK_MS_PAGAMENTO}', {{
                            method: 'POST',
                            headers: {{'Content-Type': 'application/json'}},
                            body: JSON.stringify(payload)
                        }});
                        
                        if (resp.ok) {{
                            alert(`Status (${{status}}) enviado com sucesso ao MS Pagamento. O Cliente será notificado via SSE.`);
                            window.location.href = '/sucesso';
                        }} else {{
                            alert('Erro ao enviar status ao MS Pagamento.');
                        }}
                    }}
                </script>
            </body>
            </html>
        """
    return "Transação não encontrada", 404

@app.route('/iniciar-transacao', methods=['POST'])
def iniciar_transacao():
    data = request.get_json()
    
    id_transacao = f"TRANS-{data['ID_leilao']}-{int(time.time())}-{random.randint(100, 999)}"
    link_pagamento = f"http://localhost:{PORTA_PAGAMENTO_EXTERNO}/pagamento/{id_transacao}"
    
    transacoes[id_transacao] = {
        'valor': data['valor'],
        'ID_leilao': data['ID_leilao'],
        'ID_usuario': data['ID_usuario'],
        'status': 'pendente',
        'link': link_pagamento
    }
    
    print(f"🔗 Sistema Externo: Transação {id_transacao} iniciada. Link gerado: {link_pagamento}")
    
    return jsonify({
        "id_transacao": id_transacao,
        "link_pagamento": link_pagamento
    }), 201

@app.route('/sucesso', methods=['GET'])
def sucesso():
    return "Pagamento simulado concluído. Verifique o console de notificações do cliente.", 200

if __name__ == "__main__":
    print(f"🌐 Sistema de Pagamento Externo (Simulado) rodando na porta {PORTA_PAGAMENTO_EXTERNO}")
    app.run(port=PORTA_PAGAMENTO_EXTERNO, debug=False)