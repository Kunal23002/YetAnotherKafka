.PHONY: build up down logs clean producer consumer topics ps stats help

# Build Docker images
build:
	@echo "Building Docker images..."
	docker-compose build

# Start the cluster
up:
	@echo "Starting YetAnotherKafka cluster..."
	docker-compose up -d
	@echo "Cluster started! Dashboard available at http://localhost:8000"

# Stop the cluster
down:
	@echo "Stopping YetAnotherKafka cluster..."
	docker-compose down

# View logs
logs:
	docker-compose logs -f

# Clean everything (including volumes)
clean:
	@echo "Cleaning up..."
	docker-compose down -v
	docker system prune -f

# Build Docker images for producers/consumers
build-clients:
	@echo "Building client images..."
	docker build -t yak_producer:latest -f docker/Dockerfile.producer .
	docker build -t yak_consumer:latest -f docker/Dockerfile.consumer .

# CLI commands (requires orchestrator to be running)
producer:
	@python3 -m src.orchestrator.cli producer $(filter-out $@,$(MAKECMDGOALS))

consumer:
	@python3 -m src.orchestrator.cli consumer $(filter-out $@,$(MAKECMDGOALS))

topics:
	@python3 -m src.orchestrator.cli topics

ps:
	@python3 -m src.orchestrator.cli ps

stats:
	@python3 -m src.orchestrator.cli stats

# Help
help:
	@echo "YetAnotherKafka - Makefile Commands"
	@echo ""
	@echo "Cluster Management:"
	@echo "  make build          - Build Docker images"
	@echo "  make up             - Start the cluster"
	@echo "  make down           - Stop the cluster"
	@echo "  make logs           - View cluster logs"
	@echo "  make clean          - Clean everything (including data)"
	@echo ""
	@echo "Client Management:"
	@echo "  make build-clients  - Build producer/consumer images"
	@echo "  make producer <topic> - Create a producer"
	@echo "  make consumer <topic> - Create a consumer"
	@echo ""
	@echo "Monitoring:"
	@echo "  make topics         - List all topics"
	@echo "  make ps             - List active containers"
	@echo "  make stats          - Show cluster statistics"
	@echo ""
	@echo "Dashboard: http://localhost:8000"

# Prevent make from treating arguments as targets
%:
	@:
