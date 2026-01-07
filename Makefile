dev-up:
	@echo "Starting dev (Kafka, Kafka-UI)"
	docker-compose -f docker-compose.yml up -d
	docker-compose -f docker-compose.yml ps

dev-down:
	@echo "Shutting down dev (kafka, kafka-ui))"
	docker-compose -f docker-compose.yml down
