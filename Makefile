PYTHON ?= python3
BACKEND_PORT ?= 5001
FRONT_PORT ?= 3000
REDIS_PORT ?= 6379
REDIS_DB ?= 13

VENV := .venv
VENV_PYTHON := $(VENV)/bin/python
VENV_PIP := $(VENV)/bin/pip

BACK_PID := /tmp/real-time-chat-back.pid
FRONT_PID := /tmp/real-time-chat-front.pid

.DEFAULT_GOAL := help

.PHONY: help install redis back front up down

help:
	@echo "Comandos disponíveis:"
	@echo "  make install - instala dependências"
	@echo "  make redis   - inicia Redis"
	@echo "  make back    - inicia Flask"
	@echo "  make front   - inicia frontend"
	@echo "  make up      - inicia todos os serviços"
	@echo "  make down    - encerra todos os serviços"

install:
	$(PYTHON) -m venv $(VENV)
	$(VENV_PIP) install --upgrade pip
	$(VENV_PIP) install -r requirements-runtime.txt

redis:
	@command -v docker >/dev/null 2>&1 || { echo "ERRO: Docker não encontrado."; exit 1; }
	@docker compose up -d redis

back:
	@command -v docker >/dev/null 2>&1 || { echo "ERRO: Docker não encontrado."; exit 1; }
	@CID=$$(docker compose ps -q redis); \
	if [ -z "$$CID" ]; then echo "Execute make redis primeiro."; exit 1; fi; \
	RHOST=$$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$$CID"); \
	echo $$ > $(BACK_PID); \
	REDIS_HOST="$$RHOST" REDIS_PORT=$(REDIS_PORT) REDIS_DB=$(REDIS_DB) FLASK_DEBUG=0 \
	exec $(VENV_PYTHON) run.py $(BACKEND_PORT)

front:
	@echo $$ > $(FRONT_PID)
	@FRONT_PORT=$(FRONT_PORT) exec $(VENV_PYTHON) frontend/server.py

up: redis
	@set -eu; \
	CID=$$(docker compose ps -q redis); \
	RHOST=$$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$$CID"); \
	PY=$$(if [ -x "$(VENV_PYTHON)" ]; then echo "$(VENV_PYTHON)"; else command -v $(PYTHON); fi); \
	REDIS_HOST="$$RHOST" REDIS_PORT=$(REDIS_PORT) REDIS_DB=$(REDIS_DB) FLASK_DEBUG=0 \
	$$PY run.py $(BACKEND_PORT) & BACK_PID=$$!; \
	echo $$BACK_PID > $(BACK_PID); \
	FRONT_PORT=$(FRONT_PORT) $$PY frontend/server.py & FRONT_PID=$$!; \
	echo $$FRONT_PID > $(FRONT_PID); \
	echo ""; \
	echo "Frontend: http://localhost:$(FRONT_PORT)"; \
	echo "Backend:  http://localhost:$(BACKEND_PORT)"; \
	echo "Redis:    $$RHOST:$(REDIS_PORT) DB $(REDIS_DB)"; \
	echo "Pressione Ctrl+C para encerrar."; \
	cleanup() { \
		kill $$BACK_PID $$FRONT_PID 2>/dev/null || true; \
		wait $$BACK_PID $$FRONT_PID 2>/dev/null || true; \
		rm -f $(BACK_PID) $(FRONT_PID); \
	}; \
	trap cleanup INT TERM EXIT; \
	wait

down:
	@for FILE in $(BACK_PID) $(FRONT_PID); do \
		if [ -f "$$FILE" ]; then \
			PID=$$(cat "$$FILE"); \
			kill "$$PID" 2>/dev/null || true; \
			rm -f "$$FILE"; \
		fi; \
	done
	@command -v docker >/dev/null 2>&1 || { echo "ERRO: Docker não encontrado."; exit 1; }
	@docker compose down
	@echo "Serviços encerrados."