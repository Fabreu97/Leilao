# Avaliação 04 - 

Implemente uma aplicação web de Leilão e um sistema de pagamento

### Instalação de Dependências

  Comando de instalação do redis-server
```
  sudo apt install redis-server
```

  Inicializar o serviço do redis-server
```
  sudo systemctl start redis-server
```

Para próximo comando pode ser efetuando dentro de um ambiente virtual python(venv ou conda) ou não
```
  python3 -m pip install -r requirements.txt
```

<p style="color: red">OBS.: verificar se a versão do python é a mesma onde foi instalado os pacotes ao executar os scripts python.</p>

### Execução do programa

Executar cada programa em um terminal

```
	python3 api_gateway.py
	python3 ms_leilao.py
	python3 ms_lance.py
	python3 ms_pagamento.py
	python3 ms_pagamento_externo.py
```

Depois de executado todos os microserviços e o api gateway é abrir um navegador no endereço http://localhost:5000


