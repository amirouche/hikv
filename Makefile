.PHONY: help lint types check check-with-coverage clean

# Default target - show help
help: ## Show this help message with all available targets
	@echo "hikv - Makefile targets"
	@echo "========================"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-25s\033[0m %s\n", $$1, $$2}'
	@echo ""

lint: ## Check the code with ruff
	@uv run ruff check .

types: ## Check types with ty
	@uv run ty check hikv.py tests.py

check: lint types ## Run ruff, ty and pytest
	@uv run pytest

check-with-coverage: ## Run pytest with coverage reporting (generates htmlcov/)
	@uv run pytest --cov=hikv --cov-report=term --cov-report=xml --cov-report=html

clean: ## Clean up generated files (htmlcov/, .coverage, __pycache__)
	@rm -rf .pytest_cache __pycache__ htmlcov .coverage coverage.xml hikv.egg-info
