# Chat em Tempo Real Distribuído

## 1. Descrição geral

Projeto desenvolvido para a disciplina de **Sistemas Distribuídos**. A aplicação implementa uma plataforma de chat com salas, mensagens e presença de usuários, utilizando Flask, Redis, Docker e Kubernetes.

A aplicação Flask pode executar em várias réplicas independentes. Todas compartilham o mesmo Redis, que armazena salas, mensagens, sequências, presença e eventos. O Redis Pub/Sub propaga os eventos entre as réplicas, e cada réplica os entrega aos seus clientes por **Server-Sent Events (SSE)**. Assim, usuários conectados a Pods Flask diferentes recebem mensagens, exclusões e alterações de presença em tempo real.

O sistema também oferece histórico limitado por sala, consulta incremental por sequência, idempotência no envio de mensagens, exclusão lógica (*tombstone*) e detecção de usuários offline por heartbeat. A identidade do usuário é informada como nome, sem autenticação.

## 2. Arquitetura da aplicação

### 2.1. Diagrama geral

```mermaid
flowchart TB
    subgraph CLIENTES["Clientes"]
        C1["Cliente 1 - Navegador"]
        C2["Cliente 2 - Navegador"]
    end

    subgraph K8S["Cluster Kubernetes (kind)"]
        SVCCHAT["Service chat - entrada HTTP"]

        subgraph FLASKDEP["Deployment Flask - mínimo de 2 réplicas"]
            F1["Pod Flask 1\nAPI REST + SSE + Pub/Sub"]
            F2["Pod Flask 2\nAPI REST + SSE + Pub/Sub"]
        end

        SVCREDIS["Service redis:6379"]
        REDIS["Pod Redis\nEstado compartilhado + Pub/Sub"]

        SVCCHAT --> F1
        SVCCHAT --> F2
        F1 --> SVCREDIS
        F2 --> SVCREDIS
        SVCREDIS --> REDIS
        REDIS -. "eventos Pub/Sub" .-> F1
        REDIS -. "eventos Pub/Sub" .-> F2
    end

    C1 --> SVCCHAT
    C2 --> SVCCHAT
    F1 -. "SSE" .-> C1
    F2 -. "SSE" .-> C2
```

O Service `chat` distribui as conexões entre as réplicas Flask. Cada cliente mantém sua conexão SSE com a réplica que o atendeu. O Service `redis` fornece um endereço único para todas as réplicas acessarem o mesmo Pod Redis. O Redis **não** é executado como sidecar nos Pods Flask.

### 2.2. Recursos Kubernetes

| Recurso | Quantidade/configuração | Função |
|---|---:|---|
| Deployment `flask` | 2 réplicas iniciais | Executa a API, o frontend e os serviços SSE. |
| Service `chat` | 1 (`ClusterIP`) | Ponto de entrada HTTP para a aplicação. |
| HPA `flask-hpa` | mínimo 2, máximo 5 Pods | Escala o Deployment Flask conforme o uso de CPU (alvo de 70%). |
| Deployment `redis` | 1 réplica | Mantém o estado compartilhado e executa o Pub/Sub. |
| Service `redis` | 1 (`ClusterIP`) | Permite que as réplicas Flask encontrem o Redis pelo nome `redis`. |
| ConfigMap `chat-config` | 1 | Configura endereço, porta e banco do Redis e limite do histórico. |
| PVC `redis-data` | 1 GiB | Persiste os dados do Redis. |

### 2.3. Rotas principais

| Método | Rota | Descrição |
|---|---|---|
| `POST` | `/rooms` | Cria uma sala. |
| `GET` | `/rooms` | Lista as salas. |
| `POST` | `/rooms/{id}/messages` | Envia mensagem; aceita `Idempotency-Key`. |
| `GET` | `/rooms/{id}/messages?after_seq=N` | Consulta mensagens posteriores à sequência `N`. |
| `DELETE` | `/rooms/{id}/messages/{msg_id}` | Exclui logicamente uma mensagem. Apenas o autor pode excluí-la. |
| `POST` | `/rooms/{id}/heartbeat` | Atualiza a presença do usuário. |
| `GET` | `/rooms/{id}/presence` | Lista os usuários online. |
| `GET` | `/rooms/{id}/events` | Abre o fluxo SSE de eventos da sala. |
| `GET` | `/health/live` | Verifica se o processo Flask está ativo. |
| `GET` | `/health/ready` | Verifica a disponibilidade do Redis e do subscriber Pub/Sub. |

## 3. Versões e dependências

### 3.1. Tecnologias principais

| Tecnologia | Versão utilizada/referência |
|---|---|
| Python | `3.14.10` |
| Flask | `3.1.3` |
| Redis Server | `7.4` (`redis:7.4-alpine`) |
| Docker Engine | [`29.10.1`](https://docs.docker.com/engine/release-notes/29/) como versão de referência; o projeto não fixa a versão do Engine. |
| Docker Compose | Plugin `v2`; a versão de patch não é fixada pelo projeto. |
| Kubernetes | `1.37.0` (`kindest/node:v1.37.0`, imagem configurada no script de deploy). |

### 3.2. Outras dependências

| Dependência | Versão |
|---|---|
| Flask-RESTful | `0.3.10` |
| redis-py (cliente Python do Redis) | `8.1.0` |
| pytest | `9.2.0` |
| Gunicorn | `27.0.1` |
| python-dotenv | `1.2.4` |
| kind | `0.33.0` (versão de referência para o cluster local) |
| Metrics Server | `0.9.1` |

As dependências Python estão fixadas em `requirements.txt`. O arquivo `requirements-runtime.txt` contém apenas as dependências necessárias para executar a aplicação; o `Makefile` utiliza esse arquivo no alvo `install`.

## 4. Estrutura de pastas

```text
.
├── app/
│   ├── api/                    # Rotas REST, SSE e health checks
│   ├── infrastructure/         # Conexão com Redis
│   ├── redis/                  # Configuração auxiliar do Redis
│   ├── repositories/           # Persistência e operações no Redis
│   ├── services/               # Eventos, Pub/Sub, mensagens e presença
│   ├── utils/                  # Configurações e utilitários
│   ├── __init__.py 
│   └── web.py                  # Entrega do frontend
├── frontend/   
│   ├── css/                    
│   ├── js/                     # Cliente e lógica da interface
│   └── index.html
├── k8s/
│   ├── base/
│   │   ├── configmap.yaml
│   │   ├── flask-deployment.yaml
│   │   ├── flask-service.yaml
│   │   ├── redis-deployment.yaml
│   │   ├── redis-pvc.yaml
│   │   └── redis-service.yaml
│   ├── demo-port-forward.sh    # Validação das réplicas no Kubernetes
│   ├── deploy.sh               # Criação/configuração do cluster e deploy
│   ├── hpa.yaml
│   └── kind-config.yaml
├── tests/                      # Testes unitários, integração e carga
│   ├── conftest.py
│   └── test_*.py
├── .dockerignore
├── .env.example
├── Dockerfile
├── Makefile
├── compose.yaml
├── compose-demo.sh             # Demonstração com Redis e duas réplicas Docker
├── demo.sh                     # Demonstração com dois processos Flask locais
├── debug.sh
├── pytest.ini
├── requirements-runtime.txt
├── requirements.txt
└── run.py                      # Inicialização da aplicação e serviços auxiliares
```

## 5. Execução do projeto

### 5.1. Pré-requisitos

- Git;
- Python `3.14.10`;
- Docker Engine e plugin Docker Compose v2 em execução;
- GNU Make e Bash;
- `curl`, necessário internamente pelos scripts de demonstração;
- Para a execução no Kubernetes: `kind` e `kubectl` compatíveis com o cluster `1.37.0`.

### 5.2. Clonar o repositório e instalar as dependências

```bash
git clone https://github.com/HenriqueBricoleri-Ufscar/real_time_chat.git
cd real_time_chat

# Cria .venv e instala as dependências de execução.
make install

# Ativa o ambiente virtual.
source .venv/bin/activate

# Instala também as dependências de desenvolvimento/teste, incluindo pytest.
pip install -r requirements.txt
```

### 5.3. Iniciar a aplicação e abrir no navegador

```bash
make up
```

O alvo inicia o Redis em um container Docker e executa uma instância Flask no host. Por padrão, a aplicação atende em `http://localhost:5001`; o frontend é servido pela própria aplicação Flask. Abra esse endereço no navegador.

Para encerrar a instância, pressione `Ctrl+C`. Para também parar e remover os serviços/containers do Compose, execute:

```bash
make down
```

O `Makefile` também disponibiliza `make redis` para iniciar apenas o Redis, `make back` para iniciar o Flask quando o Redis já estiver ativo e `make front` como alias de `make back` (o frontend é servido pelo mesmo processo Flask). A porta da aplicação pode ser alterada, por exemplo, com `make up BACKEND_PORT=5003`.

### 5.4. Execução no Kubernetes (opcional)

Com Docker, `kind` e `kubectl` instalados e o Docker daemon acessível pelo usuário atual, execute:

```bash
./k8s/deploy.sh
```

O script constrói a imagem Flask, cria ou reutiliza o cluster kind, carrega a imagem no cluster e aplica os recursos Redis, Flask, Services, ConfigMap, PVC e HPA.

Para abrir a interface pelo Service Kubernetes, mantenha o port-forward ativo:

```bash
kubectl --context kind-real-time-chat port-forward service/chat 5000:80
```

Acesse `http://localhost:5000` no navegador. O script de validação de duas réplicas é apresentado na seção seguinte.

## 6. Testes

Execute os testes com o ambiente virtual ativado. Os testes de integração e de carga precisam acessar o Redis. Como o serviço Redis do `compose.yaml` não publica a porta no host, inicie-o e exporte o endereço do container antes de executar `pytest` ou `demo.sh`.

### 6.1. Preparar o Redis para os testes locais

```bash
make redis

REDIS_CONTAINER_ID="$(docker compose ps -q redis)"
export REDIS_HOST="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$REDIS_CONTAINER_ID")"
export REDIS_PORT=6379
export REDIS_DB=13
```

### 6.2. Suíte automatizada

```bash
pytest -q
```

O comando executa os testes unitários e de integração definidos em `tests/`, incluindo os cenários com duas instâncias Flask compartilhando Redis.

### 6.3. Testes de carga

```bash
pytest -m load -q
```

Os testes em `tests/test_message_load.py` enviam requisições concorrentes com até 24 workers. São avaliados cenários com 96 mensagens (todas retidas) e 180 mensagens (histórico limitado a 32). As verificações cobrem respostas HTTP 201, sequências sem duplicatas ou lacunas, retenção das mensagens mais recentes e consistência do histórico de eventos.

### 6.4. Demonstração local com duas instâncias Flask

```bash
KEEP_LOGS=1 bash demo.sh
```

O script inicia duas instâncias Flask nas portas `5001` e `5002`, conectadas ao mesmo Redis. Em seguida, valida a comunicação entre clientes conectados às instâncias diferentes: criação de mensagens, entrega por SSE, exclusão lógica, presença online/offline e ordem dos eventos. As portas `5001` e `5002` devem estar livres; encerre antes qualquer instância local iniciada por `make up` ou `make back`. Com `KEEP_LOGS=1`, os logs temporários são preservados.

### 6.5. Demonstração com Docker Compose

```bash
KEEP_LOGS=1 bash compose-demo.sh
```

Esse script constrói e inicia os serviços definidos em `compose.yaml` — Redis e duas réplicas Flask (`app-a` e `app-b`) — e verifica o compartilhamento de estado e a propagação dos eventos entre elas. Ao terminar, encerre os serviços com `make down`.

### 6.6. Demonstração no Kubernetes

Após executar `./k8s/deploy.sh`, execute:

```bash
KEEP_K8S_LOGS=1 ./k8s/demo-port-forward.sh
```

O script verifica a saúde do cluster e dos Pods e testa a comunicação entre duas réplicas Flask por meio de conexões independentes. Os logs de diagnóstico são preservados com `KEEP_K8S_LOGS=1`.