# Market tests run in a throwaway container from the live site's image, with THIS folder's code
# (a branch or worktree), not inside the live container: the live site runs the deployed copy
# (deploy/update_market.sh), so testing there would test `main`, not your changes. No network,
# your own user (so no root-owned files), and .env is hidden.
MARKET_IMAGE ?= pokemon-momentum-pokemon-momentum
TEST_RUN = docker run --rm --network none --user $$(id -u):$$(id -g) -e HOME=/tmp \
	-e PYTHONDONTWRITEBYTECODE=1 -v "$(CURDIR)":/app -v /dev/null:/app/.env:ro -w /app $(MARKET_IMAGE)

.PHONY: test test-all test-api test-frontend check-fastapi

test:
	$(TEST_RUN) python tests/run_with_coverage.py

test-all:
	$(TEST_RUN) python -m pytest -q -p no:cacheprovider tests

test-api:
	$(TEST_RUN) python -m pytest -q -p no:cacheprovider tests/test_api_routes.py

check-fastapi:
	$(TEST_RUN) python -c "import fastapi; print(fastapi.__version__)"

# Storefront (poke6s.com) tests; see storefront/README.md. The image that serves the site has
# no test tools (storefront/Dockerfile), so the tests run in its "test" stage, built from this
# folder's storefront/ and given the code read-only.
.PHONY: test-storefront
test-storefront:
	docker build -q --target test -t poke6s-storefront-test storefront >/dev/null
	docker run --rm --user $$(id -u):$$(id -g) -v $(CURDIR)/storefront:/app/storefront:ro -w /app \
		poke6s-storefront-test python -m pytest -q -p no:cacheprovider storefront/tests
