.PHONY: help up down app seed install

help: ## Show this help message
	@echo "Available commands:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

install: ## Install all dependencies
	@echo "Installing dependencies..."
	pnpm install

up: ## Start the Kafka cluster and services
	@echo "Starting Kafka cluster and services..."
	cd docker && docker compose up -d

down: ## Stop the Kafka cluster and services
	@echo "Stopping Kafka cluster and services..."
	cd docker && docker compose down

app: ## Start the CoffeeShop orders application
	@echo "Starting CoffeeShop orders application..."
	@echo "TODO: Implement app startup"
	# pnpm --filter orders-api run dev &
	# pnpm --filter orders-worker run dev

seed: ## Seed the system with sample data
	@echo "Seeding system with sample data..."
	@echo "TODO: Implement data seeding"
	# pnpm --filter orders-api run seed

clean: ## Clean up all containers and volumes
	@echo "Cleaning up containers and volumes..."
	cd docker && docker compose down -v --remove-orphans
