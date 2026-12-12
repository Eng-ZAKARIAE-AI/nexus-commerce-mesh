DOCKER ?= docker
DC = $(DOCKER) compose
.PHONY: up verify down secrets test-orders

up: secrets
	$(DC) up -d --build --wait --wait-timeout 180

.env:
	$(DOCKER) run --rm --user 65534:65534 --memory 64m python:3.12.12-alpine python -c "import secrets; [print(k+'='+secrets.token_hex(24)) for k in 'ORDERS_DB INVENTORY_DB PAYMENT_DB MONGO_PASSWORD MONGO_KEY CUSTOMER_PASSWORD ADMIN_PASSWORD GRAFANA_PASSWORD'.split()]" > .env.tmp
	mv .env.tmp .env

secrets: .env
	@grep -q '^ORDER_CLIENT_SECRET=' .env || $(DOCKER) run --rm --user 65534:65534 --memory 64m python:3.12.12-alpine python -c "import secrets; print('ORDER_CLIENT_SECRET='+secrets.token_hex(32))" >> .env

test-orders:
	mvn -B -ntp -f order-service/pom.xml verify -DfailIfNoTests=true

verify:
	$(DC) ps
	$(DC) run --rm --no-deps bootstrap verify

down:
	$(DC) down
